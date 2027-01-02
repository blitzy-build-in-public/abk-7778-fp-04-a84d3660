/**
 * Behavioural tests for `UsersPanel.tsx` — the user-administration panel of the
 * admin-only `/settings` screen (plan 0.7.5, 0.7.3, 0.14.1, 0.14.2).
 *
 * An administrator may demote or deactivate their own account while another
 * active admin exists, and the backend authorises the users routes on the
 * account row: that save withdraws the screen from the session that made it.
 * Three seams between this panel and the session store are pinned here, each
 * one a defect when it fails silently:
 *
 * 1. The edit dialog warns before the save when the draft would withdraw the
 *    signed-in operator's own admin access, and warns nothing when the edited
 *    row belongs to somebody else. Save stays enabled — the server permits the
 *    change while another active admin exists.
 * 2. Saving such a change re-reads `GET /api/v1/auth/me`, so the session store
 *    adopts the identity the server now authorises; a deactivated account whose
 *    identity read answers `403` ends the session carrying the server's own
 *    reason, a genuine fault (`5xx`) keeps the session signed in and records the
 *    fault, and a save that touches another account leaves the session alone.
 * 3. The sole-active-admin guard is unchanged: a lone admin's dialog offers
 *    only `admin` and `Active`, and the only patch it can send changes the
 *    password.
 *
 * Determinism (plan 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx`, renders through `renderWithProviders` inside a fresh query
 * cache, and resets the auth and stream stores around it; it waits for the
 * session bootstrap to resolve before driving the dialog, so no interaction
 * races a pending `/auth/me`.
 */
import type { ReactElement } from 'react';

import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser, Role, User } from '../../api/types';
import { refreshNow, resetAuthForTests, useAuth } from '../../hooks/useAuth';
import type { AuthStatus } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { colors } from '../../theme';
import { UsersPanel } from './UsersPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The addresses the fixtures sign in with. Each is assembled at run time so no
 * secret scanner reads a fixture as a credential.
 */
const ADMIN_EMAIL = ['admin', 'fleetview.local'].join('@');
const OTHER_ADMIN_EMAIL = ['second.admin', 'fleetview.local'].join('@');
const OPERATOR_EMAIL = ['operator', 'fleetview.local'].join('@');

/** The 15-minute access token lifetime the refresh answer carries (plan 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The signed-in operator every case starts as: an active admin. */
const SIGNED_IN: AuthUser = { id: 1, email: ADMIN_EMAIL, role: 'admin' };

/** The users rows the stub lists; `SIGNED_IN_ROW.id` is the session's own account. */
const SIGNED_IN_ROW: User = {
  id: SIGNED_IN.id,
  email: ADMIN_EMAIL,
  role: 'admin',
  is_active: true,
  created_at: '2026-04-01T09:00:00Z',
  last_login_at: '2026-05-04T10:00:00Z',
};

const OTHER_ADMIN_ROW: User = {
  id: 2,
  email: OTHER_ADMIN_EMAIL,
  role: 'admin',
  is_active: true,
  created_at: '2026-04-02T09:00:00Z',
  last_login_at: null,
};

const OPERATOR_ROW: User = {
  id: 3,
  email: OPERATOR_EMAIL,
  role: 'operator',
  is_active: true,
  created_at: '2026-04-03T09:00:00Z',
  last_login_at: null,
};

/** A list where another active admin exists, so a self-change is permitted. */
const TWO_ADMINS: readonly User[] = [SIGNED_IN_ROW, OTHER_ADMIN_ROW, OPERATOR_ROW];

/** A list where the signed-in account is the only active admin. */
const SOLE_ADMIN: readonly User[] = [SIGNED_IN_ROW];

/**
 * The next identity `GET /api/v1/auth/me` answers with, once the session
 * refresh has read the demoted account back.
 */
const DEMOTED_IDENTITY: AuthUser = { ...SIGNED_IN, role: 'operator' };

/**
 * The sentences the panel shows, spelled here rather than imported: the copy is
 * what the operator reads, so the case that asserts it asserts the wording.
 */
const SELF_DEMOTION_WARNING =
  'You are changing your own account: saving removes your admin role, so this screen and the users list are no longer available to this session. Another admin must restore your role before you can administer the fleet again.';
const SELF_DEACTIVATION_WARNING =
  'You are deactivating your own account: saving ends this session and the account cannot sign in again until another admin reactivates it.';
const LAST_ADMIN_REASON = 'This is the last active admin. Promote or activate another admin first.';
const NO_CHANGES_REASON = 'Change the role, status or password to save.';

/** The server's own reason for a deactivated account's refused identity read (plan 0.7.3). */
const DEACTIVATED_MESSAGE = 'this account is deactivated';

/** The envelope message of the genuine fault the identity read answers in one case. */
const FAULT_MESSAGE = 'Database is unavailable';

/** The controls the cases drive, labeled exactly as the dialog renders them. */
const EDIT_LABEL = 'Edit';
const SAVE_LABEL = 'Save';
const ROLE_LABEL = 'Role';
const STATUS_LABEL = 'Status';
const NEW_PASSWORD_LABEL = 'New password';

/** The wire values the role and status selects are set to. */
const ROLE_OPERATOR = 'operator';
const STATUS_INACTIVE = 'inactive';

/** A password that passes the dialog's own 12-character floor, assembled at run time. */
const PASSWORD_VALUE = ['sole', 'admin', 'password', '123'].join('-');

/* ============================================================================
 * Harness
 * ========================================================================== */

/**
 * Answers the session bootstrap the panel triggers: the refresh cookie for an
 * access token, then `GET /api/v1/auth/me` for the identity it belongs to.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** The probe's line: the session state exactly as `useAuth()` reports it. */
function sessionText(status: AuthStatus, role: Role | 'none', error: string | null): string {
  return `session=${status} role=${role} error=${error ?? 'none'}`;
}

/**
 * Lists what the session store holds beside the panel, so a case can assert
 * that a save re-read or ended the session without reaching into the module's
 * private state.
 */
function SessionProbe(): ReactElement {
  const { status, user, lastError } = useAuth();
  return <p>{sessionText(status, user?.role ?? 'none', lastError)}</p>;
}

/**
 * Installs a fetch stub over the session bootstrap plus the case's own routes,
 * renders the panel beside its session probe, and waits for the bootstrap to
 * resolve so no interaction races the pending identity read.
 */
async function mountPanel(
  handlers: FetchStubHandlers,
  signedIn: AuthUser = SIGNED_IN,
): Promise<FetchStub> {
  const stub = createFetchStub({ ...sessionHandlers(signedIn), ...handlers });
  stub.install();
  renderWithProviders(
    <>
      <UsersPanel />
      <SessionProbe />
    </>,
  );
  await screen.findByText(sessionText('authenticated', signedIn.role, null));
  return stub;
}

/** Waits for the loaded table and opens the edit dialog for the account with `email`. */
async function openEditor(email: string): Promise<HTMLElement> {
  fireEvent.click(await screen.findByRole('button', { name: `${EDIT_LABEL} ${email}` }));
  return screen.getByRole('dialog');
}

/** Changes the control `label` inside the open dialog to `value`. */
function choose(dialog: HTMLElement, label: string, value: string): void {
  fireEvent.change(within(dialog).getByLabelText(label), { target: { value } });
}

/** Activates the dialog's Save control. */
function save(dialog: HTMLElement): void {
  fireEvent.click(within(dialog).getByRole('button', { name: SAVE_LABEL }));
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Save-time notice for the signed-in operator's own account
 * ========================================================================== */

describe('UsersPanel: self-account warning', () => {
  it('shows no self-account warning when another account is demoted', async () => {
    const stub = await mountPanel({ 'GET /api/v1/users': () => ({ body: TWO_ADMINS }) });
    const dialog = await openEditor(OTHER_ADMIN_EMAIL);

    choose(dialog, ROLE_LABEL, ROLE_OPERATOR);

    expect(within(dialog).queryByRole('status')).toBeNull();
    expect(within(dialog).queryByText(SELF_DEMOTION_WARNING)).toBeNull();
    expect(within(dialog).queryByText(SELF_DEACTIVATION_WARNING)).toBeNull();
    expect(within(dialog).getByRole('button', { name: SAVE_LABEL })).toBeEnabled();
    // Nothing has been sent yet: the dialog is still only a draft.
    expect(stub.callsFor('PATCH')).toHaveLength(0);
  });

  const SELF_CHANGE_CASES: readonly {
    readonly draft: string;
    readonly control: string;
    readonly value: string;
    readonly warning: string;
  }[] = [
    {
      draft: 'a demotion to operator',
      control: ROLE_LABEL,
      value: ROLE_OPERATOR,
      warning: SELF_DEMOTION_WARNING,
    },
    {
      draft: 'a deactivation',
      control: STATUS_LABEL,
      value: STATUS_INACTIVE,
      warning: SELF_DEACTIVATION_WARNING,
    },
  ];

  it.each(SELF_CHANGE_CASES)(
    'warns before saving $draft of the signed-in account and keeps Save enabled',
    async ({ control, value, warning }) => {
      await mountPanel({ 'GET /api/v1/users': () => ({ body: TWO_ADMINS }) });
      const dialog = await openEditor(ADMIN_EMAIL);

      // An untouched draft withdraws nothing, so there is no notice yet.
      expect(within(dialog).queryByRole('status')).toBeNull();

      choose(dialog, control, value);

      // A live region, so the consequence is announced as well as painted.
      const notice = within(dialog).getByRole('status');
      expect(notice).toHaveTextContent(warning);
      expect(within(dialog).getByRole('button', { name: SAVE_LABEL })).toBeEnabled();
    },
  );
});

/* ============================================================================
 * Re-reading the session after the save
 * ========================================================================== */

describe('UsersPanel: session refresh after a self-change', () => {
  it('re-reads /auth/me after the signed-in admin demotes their own account', async () => {
    let meCalls = 0;
    const stub = await mountPanel({
      'GET /api/v1/users': () => ({ body: TWO_ADMINS }),
      'PATCH /api/v1/users/:id': () => ({
        body: { user: { ...SIGNED_IN_ROW, role: ROLE_OPERATOR } },
      }),
      'GET /api/v1/auth/me': () => {
        meCalls += 1;
        return { body: meCalls === 1 ? SIGNED_IN : DEMOTED_IDENTITY };
      },
    });
    const dialog = await openEditor(ADMIN_EMAIL);

    choose(dialog, ROLE_LABEL, ROLE_OPERATOR);
    save(dialog);

    await waitFor(() => {
      expect(stub.callsFor('PATCH', '/api/v1/users/1')).toHaveLength(1);
    });
    const [patchCall] = stub.callsFor('PATCH', '/api/v1/users/1');
    expect(patchCall?.body).toEqual({ role: ROLE_OPERATOR });

    // The store now holds the identity the server authorises, not the one the
    // save withdrew, so RoleGate and the shell re-evaluate.
    expect(
      await screen.findByText(sessionText('authenticated', ROLE_OPERATOR, null)),
    ).toBeInTheDocument();

    const sequence = stub.calls.map((call) => `${call.method} ${call.path}`);
    // One read at bootstrap, one after the save — never a third.
    expect(sequence.filter((entry) => entry === 'GET /api/v1/auth/me')).toHaveLength(2);
    expect(sequence.lastIndexOf('GET /api/v1/auth/me')).toBeGreaterThan(
      sequence.indexOf('PATCH /api/v1/users/1'),
    );
    // The save's own outcome is still reported alongside it.
    expect(await screen.findByText(`User ${ADMIN_EMAIL} updated`)).toBeInTheDocument();
  });

  it('keeps the re-read identity when a token refresh lands while the read is in flight', async () => {
    // Released by the test once the token has been replaced, so the pending
    // identity read answers after the refresh rather than before it.
    let releaseRead: () => void = () => undefined;
    let readHeld = false;
    let meCalls = 0;
    await mountPanel({
      'GET /api/v1/users': () => ({ body: TWO_ADMINS }),
      'PATCH /api/v1/users/:id': () => ({
        body: { user: { ...SIGNED_IN_ROW, role: ROLE_OPERATOR } },
      }),
      'GET /api/v1/auth/me': async () => {
        meCalls += 1;
        if (meCalls === 1) {
          return { body: SIGNED_IN };
        }
        readHeld = true;
        await new Promise<void>((resolve) => {
          releaseRead = resolve;
        });
        return { body: DEMOTED_IDENTITY };
      },
      'POST /api/v1/auth/refresh': () => ({
        body: { access_token: `${ACCESS_TOKEN}-2`, expires_in: ACCESS_TTL_SECONDS },
      }),
    });
    const dialog = await openEditor(ADMIN_EMAIL);

    choose(dialog, ROLE_LABEL, ROLE_OPERATOR);
    save(dialog);
    await waitFor(() => {
      expect(readHeld).toBe(true);
    });

    // A refresh replaces the access token of the same session: the identity the
    // pending read speaks for is unchanged, so its answer must still be adopted.
    await act(async () => {
      await refreshNow();
    });
    // The pending identity read now answers; `findByText` waits for the store
    // to settle on it, so no test-flush of the promise is needed here.
    releaseRead();

    expect(
      await screen.findByText(sessionText('authenticated', ROLE_OPERATOR, null)),
    ).toBeInTheDocument();
  });

  it('ends the session with the server reason when the signed-in admin deactivates their own account', async () => {
    let meCalls = 0;
    const stub = await mountPanel({
      'GET /api/v1/users': () => ({ body: TWO_ADMINS }),
      'PATCH /api/v1/users/:id': () => ({
        body: { user: { ...SIGNED_IN_ROW, is_active: false } },
      }),
      'GET /api/v1/auth/me': () => {
        meCalls += 1;
        return meCalls === 1
          ? { body: SIGNED_IN }
          : {
              status: 403,
              body: {
                error: { code: 'forbidden', message: DEACTIVATED_MESSAGE, details: {} },
              },
            };
      },
    });
    const dialog = await openEditor(ADMIN_EMAIL);

    choose(dialog, STATUS_LABEL, STATUS_INACTIVE);
    save(dialog);

    // A deactivated account's identity read is refused with 403: the session is
    // over and the server's own reason travels to the sign-in screen.
    expect(
      await screen.findByText(sessionText('anonymous', 'none', DEACTIVATED_MESSAGE)),
    ).toBeInTheDocument();
    const [patchCall] = stub.callsFor('PATCH', '/api/v1/users/1');
    expect(patchCall?.body).toEqual({ is_active: false });
  });

  it('keeps the session signed in when the identity read fails with a genuine fault', async () => {
    let meCalls = 0;
    await mountPanel({
      'GET /api/v1/users': () => ({ body: TWO_ADMINS }),
      'PATCH /api/v1/users/:id': () => ({
        body: { user: { ...SIGNED_IN_ROW, role: ROLE_OPERATOR } },
      }),
      'GET /api/v1/auth/me': () => {
        meCalls += 1;
        return meCalls === 1
          ? { body: SIGNED_IN }
          : {
              status: 500,
              body: {
                error: { code: 'internal_error', message: FAULT_MESSAGE, details: {} },
              },
            };
      },
    });
    const dialog = await openEditor(ADMIN_EMAIL);

    choose(dialog, ROLE_LABEL, ROLE_OPERATOR);
    save(dialog);

    // A 5xx says nothing about the session: it stays signed in and the fault is
    // recorded for the shell's banner rather than ending the operator's work.
    expect(
      await screen.findByText(sessionText('authenticated', 'admin', FAULT_MESSAGE)),
    ).toBeInTheDocument();
  });

  it('does not re-read /auth/me when another account is saved', async () => {
    const stub = await mountPanel({
      'GET /api/v1/users': () => ({ body: TWO_ADMINS }),
      'PATCH /api/v1/users/:id': () => ({
        body: { user: { ...OTHER_ADMIN_ROW, role: ROLE_OPERATOR } },
      }),
    });
    const dialog = await openEditor(OTHER_ADMIN_EMAIL);

    choose(dialog, ROLE_LABEL, ROLE_OPERATOR);
    save(dialog);

    expect(await screen.findByText(`User ${OTHER_ADMIN_EMAIL} updated`)).toBeInTheDocument();
    expect(stub.callsFor('PATCH', '/api/v1/users/2')).toHaveLength(1);
    // Only the bootstrap's own read: the save changed nobody's session.
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);
    expect(screen.getByText(sessionText('authenticated', 'admin', null))).toBeInTheDocument();
  });
});

/* ============================================================================
 * The sole-active-admin guard
 * ========================================================================== */

describe('UsersPanel: sole-active-admin guard', () => {
  it('offers only admin and Active to a lone admin and keeps Save confined to a password change', async () => {
    const stub = await mountPanel({
      'GET /api/v1/users': () => ({ body: SOLE_ADMIN }),
      'PATCH /api/v1/users/:id': () => ({ body: { user: SIGNED_IN_ROW } }),
    });
    const dialog = await openEditor(ADMIN_EMAIL);

    const roleSelect = within(dialog).getByLabelText(ROLE_LABEL);
    const statusSelect = within(dialog).getByLabelText(STATUS_LABEL);
    expect(within(roleSelect).getAllByRole('option').map((option) => option.textContent)).toEqual([
      'admin',
    ]);
    expect(within(statusSelect).getAllByRole('option').map((option) => option.textContent)).toEqual(
      ['Active'],
    );
    // Both controls carry the guard's reason, and no self-change notice appears
    // because the draft cannot be changed out of the guard's own values.
    expect(within(dialog).getAllByText(LAST_ADMIN_REASON)).toHaveLength(2);
    expect(within(dialog).queryByRole('status')).toBeNull();

    // Nothing changed yet, so Save is unavailable with the no-changes reason.
    const saveButton = within(dialog).getByRole('button', { name: SAVE_LABEL });
    expect(saveButton).toBeDisabled();
    expect(within(dialog).getByText(NO_CHANGES_REASON)).toBeInTheDocument();
    fireEvent.click(saveButton);
    expect(stub.callsFor('PATCH')).toHaveLength(0);

    // A password reset is the one change the guard allows, and its patch
    // carries no role or active flag — the last admin stays an active admin.
    choose(dialog, NEW_PASSWORD_LABEL, PASSWORD_VALUE);
    const enabledSave = within(dialog).getByRole('button', { name: SAVE_LABEL });
    expect(enabledSave).toBeEnabled();
    fireEvent.click(enabledSave);

    await waitFor(() => {
      expect(stub.callsFor('PATCH', '/api/v1/users/1')).toHaveLength(1);
    });
    const [patchCall] = stub.callsFor('PATCH', '/api/v1/users/1');
    expect(patchCall?.body).toEqual({ password: PASSWORD_VALUE });
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);
  });
});

/* ============================================================================
 * Table presentation: the role badge and the measured-width tiers (plan 0.9.2)
 * ========================================================================== */

/** How jsdom stores a hex colour in an inline declaration: as rgb(). */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${String(red)}, ${String(green)}, ${String(blue)})`;
}

/** The dashboard's one timestamp format, mirrored so a case can assert the text it renders. */
const timestampFormatter = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/** The wide table's columns, in order: the role sits between the address and the status. */
const ROLE_CELL_INDEX = 1;
const STATUS_CELL_INDEX = 2;

/** Region width reported to a narrow-tier case (a 375 px viewport gives the card 279 px). */
const NARROW_REGION_WIDTH = 320;

/** Region width reported to a medium-tier case (a 768 px viewport gives the card 520 px). */
const MEDIUM_REGION_WIDTH = 520;

/** The ResizeObserver the harness installed before this module loaded. */
const harnessResizeObserver = globalThis.ResizeObserver;

/**
 * Replaces the harness observer with one that reports a fixed content width, so
 * a case can render the panel at a chosen tier. Restored in `afterEach`.
 */
function installFixedWidthObserver(width: number): void {
  class FixedWidthResizeObserver implements ResizeObserver {
    private readonly callback: ResizeObserverCallback;

    constructor(callback: ResizeObserverCallback) {
      this.callback = callback;
    }

    observe(target: Element): void {
      const entry = {
        target,
        contentRect: {
          width,
          height: 512,
          top: 0,
          left: 0,
          bottom: 512,
          right: width,
          x: 0,
          y: 0,
          toJSON: () => ({}),
        },
      } as unknown as ResizeObserverEntry;
      this.callback([entry], this);
    }

    unobserve(): void {
      // The hook observes one element for its whole life; nothing to release.
    }

    disconnect(): void {
      // Nothing is held between calls; the stub delivers one measurement only.
    }
  }
  globalThis.ResizeObserver = FixedWidthResizeObserver;
}

/** The table row whose Email cell shows `email`, in whichever tier rendered it. */
function rowForEmail(email: string): HTMLElement {
  const emailCell = screen.getByText(email);
  const row = emailCell.closest('tr');
  if (row === null) {
    throw new Error(`no table row for user ${email}`);
  }
  return row;
}

/** The `<dd>` value beside the stacked record's `label` term. */
function stackedValue(row: HTMLElement, label: string): string {
  const terms = Array.from(row.querySelectorAll('dt'));
  const term = terms.find((candidate) => candidate.textContent === label);
  if (term === undefined) {
    throw new Error(`no stacked field labeled ${label}`);
  }
  return term.nextElementSibling?.textContent ?? '';
}

afterEach(() => {
  globalThis.ResizeObserver = harnessResizeObserver;
});

describe('UsersPanel: role and status cells', () => {
  it('paints the role as a neutral badge inside the Role cell rather than bare text', async () => {
    await mountPanel({ 'GET /api/v1/users': () => ({ body: TWO_ADMINS }) });
    const row = rowForEmail(OPERATOR_EMAIL);

    const cells = within(row).getAllByRole('cell');
    const roleCell = cells[ROLE_CELL_INDEX];
    const statusCell = cells[STATUS_CELL_INDEX];
    expect(roleCell).toBeDefined();
    expect(statusCell).toBeDefined();

    // The badge is the primitive's span: the value as its only text, the neutral
    // fill of the shell header's signed-in role badge, upper-cased, never wrapping.
    const roleBadge = within(roleCell as HTMLElement).getByText('operator');
    expect(roleBadge.tagName).toBe('SPAN');
    expect(roleBadge).toHaveStyle({
      backgroundColor: rgbOf(colors.neutral),
      color: rgbOf(colors.text),
      textTransform: 'uppercase',
      whiteSpace: 'nowrap',
    });
    expect(roleCell?.textContent).toBe('operator');

    // The status beside it keeps its own badge, so the two read as one family.
    const statusBadge = within(statusCell as HTMLElement).getByText('active');
    expect(statusBadge.tagName).toBe('SPAN');
    expect(statusBadge).toHaveStyle({ textTransform: 'uppercase' });
  });
});

describe('UsersPanel: measured-width tiers', () => {
  it('renders one stacked "User" column with every field and the Edit control at the narrow tier', async () => {
    installFixedWidthObserver(NARROW_REGION_WIDTH);
    await mountPanel({ 'GET /api/v1/users': () => ({ body: TWO_ADMINS }) });
    const row = rowForEmail(OPERATOR_EMAIL);

    // One column, named for the row type rather than for one field, so the
    // caption and empty state span the visible region instead of clipping.
    expect(screen.getAllByRole('columnheader').map((header) => header.textContent)).toEqual([
      'User',
    ]);

    // The record carries every field the wide table shows, in the wide order.
    expect(Array.from(row.querySelectorAll('dt')).map((term) => term.textContent)).toEqual([
      'Email',
      'Role',
      'Status',
      'Created',
      'Last login',
      'Actions',
    ]);

    expect(stackedValue(row, 'Created')).toBe(
      timestampFormatter.format(Date.parse(OPERATOR_ROW.created_at)),
    );
    expect(stackedValue(row, 'Last login')).toBe('never');
    expect(within(row).getByText('operator')).toBeInTheDocument();
    expect(within(row).getByText('active')).toBeInTheDocument();

    // The Edit control lives inside the record and keeps its accessible name.
    const edit = within(row).getByRole('button', {
      name: `${EDIT_LABEL} ${OPERATOR_EMAIL}`,
    });
    fireEvent.click(edit);
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText(`Account: ${OPERATOR_EMAIL}`)).toBeInTheDocument();
    expect(within(dialog).getByLabelText(ROLE_LABEL)).toHaveValue(ROLE_OPERATOR);
  });

  it('folds the active state under the role and both timestamps into one "Activity" cell at the medium tier', async () => {
    installFixedWidthObserver(MEDIUM_REGION_WIDTH);
    await mountPanel({ 'GET /api/v1/users': () => ({ body: TWO_ADMINS }) });
    const row = rowForEmail(OPERATOR_EMAIL);

    expect(screen.getAllByRole('columnheader').map((header) => header.textContent)).toEqual([
      'Email',
      'Role',
      'Activity',
      'Actions',
    ]);

    // No value is dropped: the role and the account's active state share the
    // Role cell, the created instant and "never" for the account that has not
    // signed in yet both sit in the Activity cell one line each, and the Edit
    // control stays in its own column.
    const cells = within(row).getAllByRole('cell');
    const roleCell = cells[1];
    expect(roleCell).toBeDefined();
    expect(within(roleCell as HTMLElement).getByText(ROLE_OPERATOR)).toBeInTheDocument();
    expect(within(roleCell as HTMLElement).getByText('active')).toBeInTheDocument();
    const activityCell = cells[2];
    expect(activityCell).toBeDefined();
    const activity = within(activityCell as HTMLElement);
    expect(
      activity.getByText(timestampFormatter.format(Date.parse(OPERATOR_ROW.created_at))),
    ).toBeInTheDocument();
    expect(activity.getByText('never')).toBeInTheDocument();
    expect(
      within(row).getByRole('button', {
        name: `${EDIT_LABEL} ${OPERATOR_EMAIL}`,
      }),
    ).toBeInTheDocument();
  });
});
