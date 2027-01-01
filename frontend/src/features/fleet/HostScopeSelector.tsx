/**
 * HostScopeSelector — the shared host scope: a host picker, a label filter and a
 * free-text host search, rendered by the app shell header and by every screen
 * that needs a host scope (plan 0.7.1, 0.7.5).
 *
 * The props are a cross-folder contract: the app shell renders the host picker
 * only — controlled from the URL, with `showLabel={false}` and
 * `showSearch={false}`, because a label filter and a host search belong to the
 * screens that apply them — and each screen renders only the fields it
 * consumes, through `value` and `onChange`. The fleet overview uses the
 * labelled selector for the label filter and the host search with
 * `showHost={false}`, because the shell's header already owns the one host
 * picker on that screen; the uptime screen and the deploy form render the host
 * picker with the fields they consume. Both modes therefore work from the same
 * component:
 *
 * - Uncontrolled (no `value`): the scope lives in this component's own state.
 * - Controlled (`value`): the selector renders from `value` and never from the
 *   internal copy, so the screen that owns the scope stays its single source of
 *   truth.
 *
 * What this component does not do:
 *
 * - It owns no server state. The host list comes straight from `useHosts`, whose
 *   15-second fallback poll and push invalidation already exist (plan 0.4.5);
 *   this file neither polls nor subscribes to a stream.
 * - It applies no filter itself. `GET /hosts` accepts `?label=&status=` only
 *   (plan 0.7.3): the chosen label is a `key=value` string the API returned and
 *   is handed on verbatim for the consumer to send as `HostFilters.label`, and
 *   `search` is a client-side term the consumer applies to its own rows. The one
 *   place the term is applied here is the host option list, as a convenience for
 *   long fleets — never as a substitute for the consumer's filter.
 * - It builds no label the API has not returned: the label options are the
 *   distinct `key=value` pairs of the hosts in the current fleet list.
 *
 * Every control is the `Field`/`Select`/`TextInput` primitive and every value
 * comes from `theme.ts` (plan 0.6.5); the global `*:focus-visible` ring in
 * `styles/tokens.css` and each control's native keyboard path are left
 * untouched.
 */
import { useId, useMemo, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement } from 'react';

import { useHosts } from '../../api/queries';
import type { HostSummary } from '../../api/types';
import { hostStatusLabel } from '../../components/ui/Badge';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Public contract
 * ========================================================================== */

/**
 * The host scope every screen shares: which host is selected, which
 * `key=value` label filters the fleet and what the operator typed to narrow the
 * host list.
 */
export interface FleetHostScope {
  /** Selected host id, or `null` for every host. */
  hostId: string | null;
  /** A `key=value` label the API has returned, or `null` for all hosts. */
  label: string | null;
  /** Free-text host filter, applied client-side by the consumer. */
  search: string;
}

/** The scope with nothing selected — the starting state of an uncontrolled selector. */
export const EMPTY_FLEET_HOST_SCOPE: FleetHostScope = { hostId: null, label: null, search: '' };

/** Props of {@link HostScopeSelector}. */
export interface HostScopeSelectorProps {
  /** Controlled scope; omitted, the selector keeps its own state. */
  value?: FleetHostScope;
  /** Receives the complete next scope on every change, controlled or not. */
  onChange?: (next: FleetHostScope) => void;
  /** Renders the host picker. Defaults to `true`. */
  showHost?: boolean;
  /** Renders the label filter. Defaults to `true`. */
  showLabel?: boolean;
  /** Renders the free-text search. Defaults to `true`. */
  showSearch?: boolean;
  /** Header density: one row, no visible labels, each control named by `aria-label`. */
  compact?: boolean;
  /**
   * Accessible name of the `role="group"` wrapper. Defaults to `'Host scope'`,
   * which names the shell's header picker; a screen rendering a subset of the
   * fields passes its own so the groups on one page announce distinctly — the
   * deploy form `Deploy host`, the uptime screen `Report host scope`, the fleet
   * filter row `Fleet filters`.
   */
  ariaLabel?: string;
  /**
   * Accessible name of the host picker: the `<label>` text in labelled mode and
   * the `aria-label` in `compact` mode. Defaults to `'Host scope'`.
   */
  hostLabel?: string;
}

/* ============================================================================
 * Constants and styles — token references only (plan 0.6.5)
 * ========================================================================== */

/**
 * Hint shown when the host list request failed. It carries no error text, no
 * code and no detail from the response: the failure is visible without leaking
 * anything (plan 0.4.7).
 */
const HOST_LIST_UNAVAILABLE_HINT = 'host list unavailable';

/**
 * One stable empty list for the loading and error states, so the memos below do
 * not re-run on every render while `useHosts` has no data yet.
 */
const NO_HOSTS: readonly HostSummary[] = [];

/**
 * Labelled mode: one row of fields that wraps. Each slot's minimum width is the
 * wrapping rule (`SLOT_STYLE`): a field that cannot hold that width beside its
 * neighbour takes a line of its own instead of shrinking inside the row.
 */
const GROUP_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'flex-start',
  gap: space[3],
};

/** Compact mode (app header): one row of controls, the tighter `space[2]` step. */
const COMPACT_GROUP_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'flex-start',
  gap: space[2],
};

/**
 * Labelled slots share the row evenly, and never shrink below two `space[8]`
 * steps plus one `space[4]` step (144 px). That floor is the wrap rule: two
 * fields that cannot sit beside each other at it move onto separate lines
 * instead of squeezing, so at 375 px each field takes the row and the whole
 * `Search hosts` placeholder (83.5 px, which a 144 px control still has room
 * for) stays readable, while three fields still share a 1280 px row.
 */
const SLOT_STYLE: CSSProperties = {
  flex: `1 1 calc(${space[8]} * 2 + ${space[4]})`,
  minWidth: `calc(${space[8]} * 2 + ${space[4]})`,
};

/**
 * Compact slots keep each control's natural width, so the header stays one row
 * and does not stretch to the viewport. The stack holds the control above its
 * hint when the host list is unavailable.
 */
const COMPACT_SLOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  flex: '0 1 auto',
  minWidth: 0,
};

/**
 * The compact-mode hint, styled exactly as `Field`'s own hint paragraph so the
 * message reads the same in both modes.
 */
const HINT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

/* ============================================================================
 * Option builders — pure functions over the API's own data
 * ========================================================================== */

/** One `<option>` of the host or label select: the value sent back, and its text. */
interface ScopeOption {
  readonly value: string;
  readonly label: string;
}

/**
 * Whether every host in the list can carry the `name (status)` suffix without
 * two options reading the same. The status word is the one
 * `components/ui/Badge` gives a host status — never the API's own token — so the
 * option reads as the same status every other surface shows (plan 0.6.2, 0.7.5).
 * Host names are unique `[a-z0-9-]` strings (plan 0.7.2), so this only fails on a
 * list that violates that; the options then fall back to bare names rather than
 * showing two identical texts.
 */
function statusLabelsDistinct(hosts: readonly HostSummary[]): boolean {
  const labels = new Set(hosts.map((host) => `${host.name} (${hostStatusLabel(host.status)})`));
  return labels.size === hosts.length;
}

/**
 * Whether a host matches the search term: its name, or one of its `key=value`
 * label pairs (a term matches either a label key or a label value).
 * Case-insensitive.
 */
function hostMatchesTerm(host: HostSummary, term: string): boolean {
  if (host.name.toLowerCase().includes(term)) {
    return true;
  }
  return Object.entries(host.labels ?? {}).some(([key, value]) =>
    `${key}=${value}`.toLowerCase().includes(term),
  );
}

/**
 * Host options in API order for the current search term.
 *
 * The selected host stays in the list even when the term does not match it:
 * dropping the active option would leave the select showing a value none of its
 * options carries.
 */
function buildHostOptions(
  hosts: readonly HostSummary[],
  term: string,
  selectedHostId: string | null,
  appendStatus: boolean,
): ScopeOption[] {
  const needle = term.trim().toLowerCase();
  const options: ScopeOption[] = [];

  for (const host of hosts) {
    const matches = needle === '' || hostMatchesTerm(host, needle);
    if (!matches && host.id !== selectedHostId) {
      continue;
    }
    options.push({
      value: host.id,
      label: appendStatus ? `${host.name} (${hostStatusLabel(host.status)})` : host.name,
    });
  }

  // The fallback option exists only while the fleet list has not answered: the
  // caller hands the selected id through unchanged while `useHosts` is loading
  // or unavailable, so the scope the consumer is bound to stays visible. Once
  // the list has answered, an id it does not carry names no host, so the caller
  // passes `null` and the picker shows "All hosts" rather than offering a raw
  // id the fleet does not know.
  if (selectedHostId !== null && !hosts.some((host) => host.id === selectedHostId)) {
    options.push({ value: selectedHostId, label: selectedHostId });
  }

  return options;
}

/**
 * Every `key=value` label the fleet list actually reported, deduplicated and
 * sorted so a reload presents the options in the same order.
 */
function collectLabels(hosts: readonly HostSummary[]): string[] {
  const labels = new Set<string>();
  for (const host of hosts) {
    for (const [key, value] of Object.entries(host.labels ?? {})) {
      labels.add(`${key}=${value}`);
    }
  }
  return [...labels].sort();
}

/**
 * Options of the label filter. "All labels" is rendered separately, so this is
 * the returned labels plus the active selection when the fleet no longer reports
 * it.
 */
function buildLabelOptions(labels: readonly string[], selected: string | null): ScopeOption[] {
  const options: ScopeOption[] = labels.map((label) => ({ value: label, label }));
  if (selected !== null && !labels.includes(selected)) {
    options.push({ value: selected, label: selected });
  }
  return options;
}

/* ============================================================================
 * HostScopeSelector
 * ========================================================================== */

/**
 * The shared host scope control: host picker, label filter and host search in a
 * `role="group"`.
 *
 * Tab order is host picker → label filter → search, the order the controls
 * render in, and every control keeps the global `:focus-visible` ring. In the
 * default (labelled) mode each control is wrapped in a `Field` whose `<label>`
 * names it; in `compact` mode the labels are omitted and each control carries
 * the same name through `aria-label`, so the accessible name survives the
 * header density. The host picker takes its name from `hostLabel` in both
 * modes — `'Host scope'` unless a screen names its own scope — so the shell's
 * header picker and a screen's picker stay distinguishable.
 */
export function HostScopeSelector({
  value,
  onChange,
  showHost = true,
  showLabel = true,
  showSearch = true,
  compact = false,
  ariaLabel = 'Host scope',
  hostLabel = 'Host scope',
}: HostScopeSelectorProps): ReactElement {
  // Uncontrolled fallback state; ignored whenever `value` is supplied, so a
  // controlled selector never renders a second copy of the scope (plan 0.14.1).
  const [internalScope, setInternalScope] = useState<FleetHostScope>(EMPTY_FLEET_HOST_SCOPE);
  const scope = value ?? internalScope;
  const { hostId: selectedHostId, label: selectedLabel, search: searchTerm } = scope;

  // Called bare on purpose: the selector lists the whole fleet — every host and
  // every label it reports — whatever label is currently selected, so picking a
  // label never narrows the options it could switch to. `useHosts` carries the
  // 15-second fallback poll and the `fleet` push invalidation (plan 0.4.5).
  const hostsQuery = useHosts();
  const hosts = hostsQuery.data ?? NO_HOSTS;
  const hostsUnavailable = hostsQuery.isError;

  /*
   * The host id the picker renders. Once the fleet list has answered, an id it
   * does not carry names no host, so the control falls back to "All hosts"
   * instead of showing and offering the raw id. Until it answers — loading or
   * unavailable — the consumer's id stays visible, because the scope cannot be
   * judged against a list the server has not sent. The consumer's own scope is
   * untouched either way: only what the control displays is derived here.
   */
  const knownHostId =
    selectedHostId !== null && hosts.some((host) => host.id === selectedHostId)
      ? selectedHostId
      : null;
  const pickedHostId = hostsQuery.data === undefined ? selectedHostId : knownHostId;

  // One generated base feeds every id this instance renders, so the shell's
  // header instance and a page instance never share a DOM id.
  const generatedId = useId();
  const baseId = `fv-host-scope-${generatedId}`;
  const hostSelectId = `${baseId}-host`;
  const labelSelectId = `${baseId}-label`;
  const searchInputId = `${baseId}-search`;
  const hostHintId = `${baseId}-host-hint`;

  const appendStatus = useMemo(() => statusLabelsDistinct(hosts), [hosts]);
  // There is no option list to narrow when `showHost` is false; the search term
  // is still recorded for the consumer, which filters its own rows.
  const hostOptions = useMemo(
    () => (showHost ? buildHostOptions(hosts, searchTerm, pickedHostId, appendStatus) : []),
    [showHost, hosts, searchTerm, pickedHostId, appendStatus],
  );
  const reportedLabels = useMemo(() => collectLabels(hosts), [hosts]);
  const labelOptions = useMemo(
    () => (showLabel ? buildLabelOptions(reportedLabels, selectedLabel) : []),
    [showLabel, reportedLabels, selectedLabel],
  );

  /**
   * The one write path: merge the patch into the current scope, hand the
   * complete next scope to `onChange`, and — uncontrolled only — store it
   * locally. A controlled selector whose parent declines to adopt the next scope
   * keeps rendering the scope it was given.
   */
  const update = (patch: Partial<FleetHostScope>): void => {
    const next: FleetHostScope = { ...scope, ...patch };
    onChange?.(next);
    if (value === undefined) {
      setInternalScope(next);
    }
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextHostId = event.target.value;
    update({ hostId: nextHostId === '' ? null : nextHostId });
  };

  const handleLabelChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextLabel = event.target.value;
    update({ label: nextLabel === '' ? null : nextLabel });
  };

  const handleSearchChange = (event: ChangeEvent<HTMLInputElement>): void => {
    update({ search: event.target.value });
  };

  const hostSelect = (
    <Select
      id={hostSelectId}
      // Compact mode renders no visible label, so the control carries its own
      // accessible name from `hostLabel`; the labelled mode points a Field
      // `<label>` at it and leaves `aria-label` off.
      aria-label={compact ? hostLabel : undefined}
      aria-describedby={compact && hostsUnavailable ? hostHintId : undefined}
      value={pickedHostId ?? ''}
      onChange={handleHostChange}
    >
      <option value="">All hosts</option>
      {hostOptions.map((option) => (
        <option key={option.value} value={option.value}>
          {option.label}
        </option>
      ))}
    </Select>
  );

  const labelSelect = (
    <Select
      id={labelSelectId}
      aria-label={compact ? 'Label' : undefined}
      value={selectedLabel ?? ''}
      onChange={handleLabelChange}
      // No host reports a label: a disabled select with the single "All labels"
      // option says the filter has nothing to offer, where an empty select
      // would look broken. A selected label the fleet stopped reporting keeps
      // the control enabled, because its option is in the list.
      disabled={labelOptions.length === 0}
    >
      <option value="">All labels</option>
      {labelOptions.map((option) => (
        <option key={option.value} value={option.value}>
          {option.label}
        </option>
      ))}
    </Select>
  );

  const searchInput = (
    <TextInput
      id={searchInputId}
      type="search"
      placeholder="Search hosts"
      aria-label={compact ? 'Search' : undefined}
      value={searchTerm}
      onChange={handleSearchChange}
    />
  );

  return (
    <div role="group" aria-label={ariaLabel} style={compact ? COMPACT_GROUP_STYLE : GROUP_STYLE}>
      {showHost ? (
        <div style={compact ? COMPACT_SLOT_STYLE : SLOT_STYLE}>
          {compact ? (
            <>
              {hostSelect}
              {hostsUnavailable ? (
                <p id={hostHintId} style={HINT_STYLE}>
                  {HOST_LIST_UNAVAILABLE_HINT}
                </p>
              ) : null}
            </>
          ) : (
            <Field
              label={hostLabel}
              hint={hostsUnavailable ? HOST_LIST_UNAVAILABLE_HINT : undefined}
            >
              {hostSelect}
            </Field>
          )}
        </div>
      ) : null}

      {showLabel ? (
        <div style={compact ? COMPACT_SLOT_STYLE : SLOT_STYLE}>
          {compact ? labelSelect : <Field label="Label">{labelSelect}</Field>}
        </div>
      ) : null}

      {showSearch ? (
        <div style={compact ? COMPACT_SLOT_STYLE : SLOT_STYLE}>
          {compact ? searchInput : <Field label="Search">{searchInput}</Field>}
        </div>
      ) : null}
    </div>
  );
}

