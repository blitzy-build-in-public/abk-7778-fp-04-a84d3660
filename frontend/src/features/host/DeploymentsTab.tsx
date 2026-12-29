/**
 * DeploymentsTab — the deployments section of `/hosts/:id`: this host's
 * configured targets, the commit that is live on it, its deployment history and
 * the two operator actions that change either, a deploy and a rollback (plan
 * 0.7.5 "Host detail → Deployments", 0.10.2 feature 7).
 *
 * The tab is a composition rather than an implementation. Three sibling modules
 * own the behaviour and this file places them and renders what the two
 * host-scoped reads return:
 *
 * - `DeployForm` starts a deploy: it picks a configured target, validates the
 *   revision, holds the idempotency key and confirms in its own dialog (plan
 *   0.1.1, 0.4.3). It reports the accepted deployment through `onStarted`, which
 *   is the only way this file learns a run exists.
 * - `DeploymentProgress` follows that run: the pushed `deploy:<id>` topic, the
 *   streamed output and the 10 s poll while a row is `running` all live inside
 *   it (plan 0.4.5). This file opens no socket, requests no ticket and holds no
 *   timer. `DeploymentProgress` renders a `Card` of its own, so it is mounted as
 *   a sibling panel and never nested inside another card.
 * - `DeploymentTable` renders the history and owns the confirmed rollback,
 *   including its role gate and its confirmation dialog. A rollback is recorded
 *   as a new `kind: 'rollback'` row and never rewrites the deployment it
 *   reverses (plan 0.7.2), which is why `onRolledBack` hands the new row's id
 *   back here: the operator follows the rollback's own output the way they
 *   follow a deploy's.
 *
 * Three rules the layout keeps:
 *
 * - **The current commit is the last success, never the newest attempt.** A
 *   failed deployment leaves the previous commit in place as the rollback target
 *   (plan 0.7.5), so the card reads the newest deployment whose status is
 *   `succeeded`, chosen by its own timestamps and id rather than by list
 *   position, so the card cannot disagree with the record if its caller ever
 *   reorders the rows. A `running` or `failed` row is never the current commit.
 * - **A deploy names a configured object, never a command.** This file shows
 *   the configured repository, remote, branch and service action as read-only
 *   reference text and constructs no argument; the request that reaches a host
 *   is built by `DeployForm` from a target id and a validated revision (plan
 *   0.4.3). Targets are administrator configuration, so there is no create, edit
 *   or delete control here (plan 0.9.2).
 * - **Every failing read says so in the card it starves.** Each card whose data
 *   comes from a query renders that query's loading, error (with a retry) or
 *   empty state in its own body, so an unreachable control plane never leaves a
 *   blank panel (plan 0.14.1).
 *
 * Every colour, length, radius, shadow and font below is a `theme.ts` token and
 * every control is a primitive (plan 0.6.5). No server state is copied into
 * component state: the one piece of local state is the id of the deployment
 * whose output the operator is following, which names a stream and not a row.
 */
import { useCallback, useMemo, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { useParams } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useDeploymentTargets, useDeployments, useHost } from '../../api/queries';
import type {
  Deployment,
  DeploymentAccepted,
  DeploymentFilters,
  DeploymentTarget,
  RollbackResponse,
} from '../../api/types';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { DeployForm } from '../deployments/DeployForm';
import { DeploymentProgress } from '../deployments/DeploymentProgress';
import { DeploymentTable } from '../deployments/DeploymentTable';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** Panel headings; `Card` renders each as the section's `<h2>`. */
const TARGETS_TITLE = 'Deployment targets';
const CURRENT_COMMIT_TITLE = 'Current commit';
const DEPLOY_TITLE = 'Deploy';
const HISTORY_TITLE = 'History';

/** Accessible name of the targets grid, rendered as its `<caption>`. */
const TARGETS_CAPTION = 'Deployment targets';

/** Column headers of the targets grid. */
const TARGET_HEADERS = {
  repository: 'Repository',
  remote: 'Remote / branch',
  serviceAction: 'Service action',
  targetId: 'Target id',
} as const;

/** Shown in place of the tab when the route carries no host id. */
const NO_HOST_MESSAGE = 'No host selected.';

/**
 * Empty-state sentence of the targets grid. A deployment target is host
 * configuration an administrator owns (plan 0.4.2, 0.4.3), so the panel says
 * where one comes from rather than offering a control this screen does not have
 * (plan 0.9.2).
 */
const NO_TARGETS_MESSAGE =
  'No deployment targets are configured for this host. An administrator configures the repository path and the service action.';

/** Empty-state sentence of the current-commit panel while nothing has succeeded. */
const NO_SUCCESSFUL_DEPLOYMENT_MESSAGE = 'No successful deployment yet.';

/** Empty-state sentence of the history grid: the sibling's own empty state, worded for one host. */
const NO_DEPLOYMENTS_MESSAGE = 'No deployments recorded for this host yet.';

/** Calm fallbacks for a failed read whose error carried no sentence of its own. */
const TARGETS_ERROR_FALLBACK = 'Deployment targets could not be loaded.';
const DEPLOYMENTS_ERROR_FALLBACK = 'Deployments could not be loaded.';

const DEPLOYMENTS_LOADING_MESSAGE = 'Loading deployments…';

/** Label above the abbreviated commit sha of the current-commit panel. */
const COMMIT_LABEL = 'Commit';

/** Printed where a value the card needs is absent: never a blank, never "null". */
const UNKNOWN_VALUE = 'unknown';

/** Kind names as words: the history column's vocabulary, reused in the commit summary. */
const KIND_LABELS: Record<Deployment['kind'], string> = {
  deploy: 'Deploy',
  rollback: 'Rollback',
};

/* ============================================================================
 * Constants — units, geometry and formatting; none of them a design value
 * ========================================================================== */

/** Characters of a commit sha the card shows; the full value rides in `title`. */
const SHORT_SHA_LENGTH = 7;

/** Time unit conversions for the duration label. */
const MS_PER_SECOND = 1_000;
const SECONDS_PER_MINUTE = 60;
const MINUTES_PER_HOUR = 60;

/** Separates the parts of the current-commit meta line. */
const META_SEPARATOR = ' · ';

/**
 * Column widths, as percentages of the grid: the caller's own geometry,
 * forwarded verbatim by `Table` to the header and body cells. The four widths
 * total 100 %, and they are layout rather than design values.
 */
const TARGET_WIDTHS = {
  repository: '34%',
  remote: '24%',
  serviceAction: '28%',
  targetId: '14%',
} as const;

/**
 * One formatter with an explicit locale: the browser's default locale changes
 * field order and separators, so leaving it unset would lay the same instant
 * out differently on two machines. Times stay in the viewer's own zone, which
 * is what an operator comparing a deployment against a log expects.
 */
const TIMESTAMP_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  dateStyle: 'short',
  timeStyle: 'medium',
});

/**
 * One stable empty list per read while its query holds no data: a fresh `[]`
 * per render would change the identity `useMemo` below keys on and re-derive
 * the current commit on every render.
 */
const NO_DEPLOYMENTS: Deployment[] = [];
const NO_TARGETS: DeploymentTarget[] = [];

/* ============================================================================
 * Formatting and selection helpers
 * ========================================================================== */

/**
 * The sentence shown for a failed read: the server's own message when it sent
 * one, and a plain fallback when the error carries none, so an error state is
 * never an empty surface (plan 0.14.1).
 */
function errorMessage(error: ApiRequestError | null, fallback: string): string {
  if (error !== null && error.message !== '') {
    return error.message;
  }
  return fallback;
}

/** First seven characters of a commit sha; a shorter string is returned whole. */
function abbreviate(sha: string): string {
  return sha.slice(0, SHORT_SHA_LENGTH);
}

/** An ISO-8601 timestamp in the operator's locale, or `null` when it cannot be parsed. */
function timestampLabel(value: string): string | null {
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) {
    return null;
  }
  return TIMESTAMP_FORMATTER.format(new Date(parsed));
}

/**
 * How long a deployment took: `42s` under a minute, `3m 12s` under an hour and
 * `1h 04m` above it.
 */
function formatElapsed(elapsedMs: number): string {
  const totalSeconds = Math.floor(elapsedMs / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${String(totalSeconds)}s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < MINUTES_PER_HOUR) {
    return `${String(totalMinutes)}m ${String(totalSeconds % SECONDS_PER_MINUTE)}s`;
  }
  const hours = Math.floor(totalMinutes / MINUTES_PER_HOUR);
  const minutes = totalMinutes % MINUTES_PER_HOUR;
  return `${String(hours)}h ${String(minutes).padStart(2, '0')}m`;
}

/**
 * The recorded duration of a deployment, or `null` while `finished_at` is
 * absent or either timestamp cannot be parsed. A negative span — a clock
 * corrected mid-run — is clamped to zero rather than shown as negative.
 */
function durationLabel(deployment: Deployment): string | null {
  if (deployment.finished_at === null) {
    return null;
  }
  const started = Date.parse(deployment.started_at);
  const finished = Date.parse(deployment.finished_at);
  if (!Number.isFinite(started) || !Number.isFinite(finished)) {
    return null;
  }
  return formatElapsed(Math.max(0, finished - started));
}

/**
 * The one-line summary under the current commit: when it was deployed, when the
 * run finished and how long it took. Each part is dropped when the record does
 * not carry it, so the sentence never prints a placeholder for a timestamp.
 */
function metaLine(deployment: Deployment): string {
  const started = timestampLabel(deployment.started_at);
  const finished =
    deployment.finished_at === null ? null : timestampLabel(deployment.finished_at);
  const duration = durationLabel(deployment);
  const parts: string[] = [
    `${KIND_LABELS[deployment.kind]} started ${started ?? UNKNOWN_VALUE}`,
  ];
  if (finished !== null) {
    parts.push(`finished ${finished}`);
  }
  if (duration !== null) {
    parts.push(`duration ${duration}`);
  }
  return parts.join(META_SEPARATOR);
}

/** Epoch milliseconds of a deployment's start, or `-Infinity` when unparseable. */
function startOf(deployment: Deployment): number {
  const started = Date.parse(deployment.started_at);
  return Number.isFinite(started) ? started : Number.NEGATIVE_INFINITY;
}

/**
 * The newest deployment whose status is `succeeded`, or `null` when none has
 * succeeded yet (plan 0.7.5). A `running` or `failed` row is skipped on purpose:
 * a failed deploy leaves the previous commit in place as the rollback target, so
 * showing the newest attempt would claim a commit that is not live on the host.
 * Ties on `started_at` break on the row id, which makes the choice total and
 * therefore independent of the order the rows arrived in.
 */
function latestSucceeded(deployments: readonly Deployment[]): Deployment | null {
  let latest: Deployment | null = null;
  let latestStart = Number.NEGATIVE_INFINITY;
  for (const deployment of deployments) {
    if (deployment.status !== 'succeeded') {
      continue;
    }
    const started = startOf(deployment);
    if (
      latest === null ||
      started > latestStart ||
      (started === latestStart && deployment.id > latest.id)
    ) {
      latest = deployment;
      latestStart = started;
    }
  }
  return latest;
}

/**
 * The configured service action of a target, as reference text. It restates what
 * the agent will run from the host's own configuration and is never executed or
 * sent from this screen (plan 0.4.3); the simulated hosts take the compose path
 * because they carry no systemd (plan 0.10.1).
 */
function serviceActionLabel(target: DeploymentTarget): string {
  return target.service_kind === 'systemd'
    ? `systemctl restart ${target.service_name}`
    : `compose up -d ${target.service_name}`;
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /** The tab stacks its panels; `Card` carries its own padding. */
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /** A repository path or service action: monospace, breaking rather than overflowing. */
  mono: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    color: colors.text,
    overflowWrap: 'anywhere',
    minWidth: 0,
  },
  /** Secondary text: the target id, and any value the record does not carry. */
  muted: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  /** The current-commit panel: the sha row above the timing line. */
  commit: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minWidth: 0,
  },
  /** Label and sha on one line, the label muted beside the pronounced sha. */
  commitRow: {
    margin: 0,
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'baseline',
    gap: space[2],
    minWidth: 0,
  },
  commitLabel: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  commitSha: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.lg,
    lineHeight: lineHeight.tight,
    color: colors.text,
    overflowWrap: 'anywhere',
    minWidth: 0,
  },
  /** The started / finished / duration sentence. */
  meta: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * The targets grid
 * ========================================================================== */

/**
 * Columns of the configured targets. No action column: a target is host
 * configuration an administrator owns, and this tab offers no create, edit or
 * delete control (plan 0.9.2). The target id is shown muted so the history's
 * `target_id` can be traced back to the row it names.
 */
const TARGET_COLUMNS: TableColumn<DeploymentTarget>[] = [
  {
    key: 'repository',
    header: TARGET_HEADERS.repository,
    width: TARGET_WIDTHS.repository,
    render: (target) => <span style={styles.mono}>{target.repo_path}</span>,
  },
  {
    key: 'remote',
    header: TARGET_HEADERS.remote,
    width: TARGET_WIDTHS.remote,
    render: (target) => `${target.remote} @ ${target.branch}`,
  },
  {
    key: 'serviceAction',
    header: TARGET_HEADERS.serviceAction,
    width: TARGET_WIDTHS.serviceAction,
    render: (target) => (
      <span style={styles.mono} title={target.compose_file ?? undefined}>
        {serviceActionLabel(target)}
      </span>
    ),
  },
  {
    key: 'targetId',
    header: TARGET_HEADERS.targetId,
    width: TARGET_WIDTHS.targetId,
    render: (target) => <span style={styles.muted}>{String(target.id)}</span>,
  },
];

/** Identifies a target row for React's key: the target's own row id. */
function targetRowKey(target: DeploymentTarget): string {
  return String(target.id);
}

/* ============================================================================
 * Current-commit summary
 * ========================================================================== */

/** Props of the commit summary: the last succeeded deployment of this host. */
interface CommitSummaryProps {
  readonly deployment: Deployment;
}

/**
 * The commit that is live on the host: its sha abbreviated to seven characters
 * with the full forty in the `title` attribute, above the run's timing line. A
 * succeeded row with no recorded sha prints `unknown` rather than an empty cell;
 * the schema makes `to_sha` nullable for a run that failed before resolving one.
 */
function CommitSummary({ deployment }: CommitSummaryProps): ReactElement {
  const sha = deployment.to_sha;
  return (
    <div style={styles.commit}>
      <p style={styles.commitRow}>
        <span style={styles.commitLabel}>{COMMIT_LABEL}</span>
        {sha === null || sha === '' ? (
          <span style={styles.muted}>{UNKNOWN_VALUE}</span>
        ) : (
          <span style={styles.commitSha} title={sha}>
            {abbreviate(sha)}
          </span>
        )}
      </p>
      <p style={styles.meta}>{metaLine(deployment)}</p>
    </div>
  );
}

/* ============================================================================
 * The tab
 * ========================================================================== */

/**
 * The deployment the operator is following: the run the deploy form accepted or
 * the rollback row the history table created, bound to the host whose route
 * produced it so a change of host cannot carry one host's output onto another.
 */
interface TrackedDeployment {
  readonly hostId: string;
  readonly deploymentId: number;
}

/**
 * The deployments section of one host: configured targets, the current commit,
 * the deploy form with the output of the run it started, and the history with
 * its confirmed rollback.
 */
export function DeploymentsTab(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = id ?? '';

  // One filter object per host: the deployments read keys its cache on the
  // filter, so a fresh object per render would be a new key on every render.
  const filters = useMemo<DeploymentFilters>(() => ({ host_id: hostId }), [hostId]);

  const targetsQuery = useDeploymentTargets(hostId);
  // The history read has no host-id guard of its own, so the caller holds it
  // back on a route that names no host: an empty filter is a fleet-wide query.
  const deploymentsQuery = useDeployments(filters, { enabled: hostId !== '' });
  // Read for the host's display name: the deploy form and the history's
  // rollback confirmation both put it in their copy. The layout route already
  // holds this query, so it costs no extra request.
  const hostQuery = useHost(hostId);

  const [tracked, setTracked] = useState<TrackedDeployment | null>(null);

  // `onStarted` is the only signal that a deploy exists: the form owns the
  // request, the idempotency key and the confirmation, and hands the accepted
  // id over so the output of that run can be followed here.
  const handleStarted = useCallback(
    (accepted: DeploymentAccepted): void => {
      setTracked({ hostId, deploymentId: accepted.deployment_id });
    },
    [hostId],
  );

  // A rollback is a new deployment row (plan 0.7.2), so its output is followed
  // on the same terms as a deploy's.
  const handleRolledBack = useCallback(
    (result: RollbackResponse): void => {
      setTracked({ hostId, deploymentId: result.deployment_id });
    },
    [hostId],
  );

  const deployments = deploymentsQuery.data ?? NO_DEPLOYMENTS;
  const currentCommit = useMemo(() => latestSucceeded(deployments), [deployments]);

  // Every hook above runs unconditionally: an empty id disables each read on its
  // own guard, so a route without a host id costs no request and still needs no
  // conditional hook call.
  if (hostId === '') {
    return <StateMessage kind="error" message={NO_HOST_MESSAGE} />;
  }

  const targets = targetsQuery.data ?? NO_TARGETS;
  const hostName = hostQuery.data?.host.name;
  const trackedDeploymentId =
    tracked !== null && tracked.hostId === hostId ? tracked.deploymentId : null;

  const deploymentsError = deploymentsQuery.isError
    ? errorMessage(deploymentsQuery.error, DEPLOYMENTS_ERROR_FALLBACK)
    : null;

  const retryDeployments = (): void => {
    void deploymentsQuery.refetch();
  };

  let currentCommitBody: ReactElement;
  if (deploymentsError !== null) {
    currentCommitBody = (
      <StateMessage kind="error" message={deploymentsError} onRetry={retryDeployments} />
    );
  } else if (deploymentsQuery.isLoading) {
    currentCommitBody = <StateMessage kind="loading" message={DEPLOYMENTS_LOADING_MESSAGE} />;
  } else if (currentCommit === null) {
    currentCommitBody = <StateMessage kind="empty" message={NO_SUCCESSFUL_DEPLOYMENT_MESSAGE} />;
  } else {
    currentCommitBody = <CommitSummary deployment={currentCommit} />;
  }

  return (
    <div style={styles.root}>
      <Card title={TARGETS_TITLE}>
        {targetsQuery.isError ? (
          <StateMessage
            kind="error"
            message={errorMessage(targetsQuery.error, TARGETS_ERROR_FALLBACK)}
            onRetry={() => {
              void targetsQuery.refetch();
            }}
          />
        ) : (
          <Table<DeploymentTarget>
            columns={TARGET_COLUMNS}
            rows={targets}
            rowKey={targetRowKey}
            loading={targetsQuery.isLoading}
            empty={NO_TARGETS_MESSAGE}
            caption={TARGETS_CAPTION}
          />
        )}
      </Card>

      <Card title={CURRENT_COMMIT_TITLE}>{currentCommitBody}</Card>

      <Card title={DEPLOY_TITLE}>
        <DeployForm hostId={hostId} hostName={hostName} onStarted={handleStarted} />
      </Card>

      {trackedDeploymentId === null ? null : (
        <DeploymentProgress deploymentId={trackedDeploymentId} />
      )}

      <Card title={HISTORY_TITLE}>
        {deploymentsError !== null ? (
          <StateMessage kind="error" message={deploymentsError} onRetry={retryDeployments} />
        ) : (
          <DeploymentTable
            deployments={deployments}
            loading={deploymentsQuery.isLoading}
            emptyMessage={NO_DEPLOYMENTS_MESSAGE}
            hostName={hostName}
            onRolledBack={handleRolledBack}
          />
        )}
      </Card>
    </div>
  );
}

/**
 * Default export alongside the named one: both import styles resolve to the
 * same component, matching the neighbouring tabs and the dashboard primitives.
 */
export default DeploymentsTab;
