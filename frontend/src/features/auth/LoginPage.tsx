/**
 * LoginPage — the public sign-in screen of the Fleetview dashboard
 * (plan 0.7.5 row "Login"; plan 0.7.1 `features/auth/*`).
 *
 * The screen has one job: carry an operator from an empty form to a live
 * session through `hooks/useAuth.ts`'s `login()`, which owns the access token
 * and never hands it to this component (plan 0.3.2, 0.4.7). Nothing here writes
 * a credential anywhere. The password leaves component state the instant the
 * request is made, no token is rendered, and the refresh credential is an
 * HttpOnly cookie the SPA never reads.
 *
 * Composition follows the design-layer contract (plan 0.6.2, 0.6.5):
 *
 * - There is no native form element and no raw input in this file: the two
 *   fields are `Field` + `TextInput`, the action is `Button` and every outcome
 *   is `StateMessage`, all inside one `Card`. The keyboard path a form element
 *   would provide — Enter submits — is wired by hand on both inputs, and it is
 *   inert while a request is in flight or a 429 countdown is running.
 * - Every colour, space, type and radius value comes from `theme.ts`; no
 *   literal is written here. The global `*:focus-visible` ring of
 *   `styles/tokens.css` is the focus indicator and is neither restated nor
 *   suppressed.
 * - The screen sits outside `AppShell`: `/login` is public, and the shell's
 *   navigation only means something once a session exists (plan 0.7.5).
 *
 * Behaviour the plan fixes:
 *
 * - Each failure is a distinct, visible state and none is swallowed
 *   (plan 0.14.1). A `429` enters a countdown driven by the server's
 *   `Retry-After` (plan 0.7.3 rate limits); a `401` shows the server's own
 *   sentence without hinting whether the address exists; a `422` maps the
 *   envelope's `details` back onto the offending field; any other status shows
 *   its message; and a control plane that cannot be reached says so and offers
 *   a retry.
 * - A session that could not be resolved is shown here rather than swallowed:
 *   the session store records a cold-start bootstrap fault, and the end of a
 *   live session, in `useAuth().lastError`, and `RequireAuth` sends every
 *   anonymous visitor to this route — so this screen is the only surface the
 *   operator can meet that sentence on (plan 0.14.1). It is painted as an error
 *   state whose retry re-runs the session bootstrap. Once a sign-in has been
 *   attempted the form's own notice owns the message, because `useAuth().login`
 *   records the same failure in `lastError`.
 * - `?next=` is an open-redirect guard, not a destination (plan 0.3.2 security
 *   architecture): only a root-relative path survives sanitisation, so a
 *   crafted link naming another origin lands on `/`.
 * - A signed-in user who opens `/login` is redirected to the sanitised target
 *   with `replace`, and so is a successful sign-in, so Back never returns an
 *   operator to the form.
 * - Plan 0.9.2 puts SSO, self-service registration and password recovery out of
 *   scope, so the screen offers exactly one path in: email, password, sign in.
 */
import { useEffect, useRef, useState } from 'react';
import type { CSSProperties, ChangeEvent, KeyboardEvent, ReactElement } from 'react';
import { useNavigate, useSearchParams } from 'react-router';

import { ApiRequestError } from '../../api/client';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { bootstrapAuth, useAuth } from '../../hooks/useAuth';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Wording and fixed values — no design values live here (plan 0.6.5)
 * ========================================================================== */

/** Where a sign-in lands when the request carried no usable `next`. */
const DEFAULT_TARGET = '/';

/** The card heading; also the page's single `<h1>`. */
const TITLE = 'Sign in to Fleetview';

const EMAIL_LABEL = 'Email';
const PASSWORD_LABEL = 'Password';
const SUBMIT_LABEL = 'Sign in';

/** Shown while a signed-in user is being sent on to the dashboard. */
const REDIRECT_MESSAGE = 'Already signed in. Opening the dashboard…';

/**
 * Wait applied when a `429` arrives without a usable `Retry-After` header: the
 * login limit is 5 requests a minute per IP (plan 0.7.3), so a minute is the
 * window the server would have named.
 */
const RATE_LIMIT_FALLBACK_SECONDS = 60;

/** The countdown sentence; the remaining seconds are the one thing that moves. */
function rateLimitMessage(seconds: number): string {
  return `Too many attempts. Try again in ${seconds}s.`;
}

/** Names the failure plainly when the control plane cannot be reached. */
const UNREACHABLE_MESSAGE = 'Cannot reach the control plane.';

/**
 * Last-resort sentence for a `401` whose envelope carried a blank message. An
 * unknown address, a wrong password and a deactivated account must read
 * identically, or the form becomes an account-enumeration oracle (plan 0.7.3).
 */
const INVALID_CREDENTIALS_MESSAGE = 'Invalid email or password.';

/* ============================================================================
 * Target-path guard
 * ========================================================================== */

/** The first path segment of a root-relative value, up to `/`, `?` or `#`. */
function leadingSegment(value: string): string {
  const afterLeadingSlash = value.slice(1);
  const separator = afterLeadingSlash.search(/[/?#]/);
  return separator === -1 ? afterLeadingSlash : afterLeadingSlash.slice(0, separator);
}

/**
 * Whether `value` carries an ASCII control character (C0 range or DEL), read
 * from its code points rather than a character-class regex, which the lint
 * rules refuse outright.
 */
function hasControlCharacter(value: string): boolean {
  for (const character of value) {
    const code = character.codePointAt(0);
    if (code !== undefined && (code < 0x20 || code === 0x7f)) {
      return true;
    }
  }
  return false;
}

/**
 * Turn the `next` query parameter into a navigation target.
 *
 * Open-redirect guard (plan 0.3.2 security architecture): a query parameter is
 * attacker-controlled input, so the only destination it may produce is a path
 * on this origin. A value survives only when it is root-relative — one leading
 * `/`, never `//` (protocol-relative) — carries no backslash (browsers rewrite
 * `\` to `/`, which is how `/\evil.example` becomes `//evil.example`), carries
 * no control character, and has no colon in its leading segment that would read
 * as a scheme. Anything else falls back to `/`, and the value is never
 * resolved against an origin.
 */
function sanitiseNextTarget(raw: string | null): string {
  if (raw === null || raw === '') {
    return DEFAULT_TARGET;
  }
  if (!raw.startsWith('/') || raw.startsWith('//')) {
    return DEFAULT_TARGET;
  }
  if (raw.includes('\\') || hasControlCharacter(raw)) {
    return DEFAULT_TARGET;
  }
  if (leadingSegment(raw).includes(':')) {
    return DEFAULT_TARGET;
  }
  return raw;
}

/* ============================================================================
 * Failure mapping
 * ========================================================================== */

/** A form-level notice: the sentence to show and whether a retry can help. */
interface FormError {
  readonly text: string;
  readonly retryable: boolean;
}

/** Per-field validation messages, from a `422`'s `details`. */
interface FieldErrors {
  readonly email?: string;
  readonly password?: string;
}

/** The two fields this screen renders; only these are mapped from a `422`. */
const LOGIN_FIELDS = ['email', 'password'] as const;

type LoginField = (typeof LOGIN_FIELDS)[number];

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isLoginField(value: unknown): value is LoginField {
  return value === 'email' || value === 'password';
}

/**
 * The first readable message inside a field's detail value. The backend may
 * send a bare string, a list of strings (one per failed constraint) or an
 * object carrying the text under `message`, `msg` or `error`. The server's
 * wording is returned untouched — never rewritten, never replaced.
 */
function messageFromDetail(value: unknown): string | undefined {
  if (typeof value === 'string') {
    return value.trim() === '' ? undefined : value;
  }
  if (Array.isArray(value)) {
    const entries: readonly unknown[] = value;
    for (const entry of entries) {
      const message = messageFromDetail(entry);
      if (message !== undefined) {
        return message;
      }
    }
    return undefined;
  }
  if (isRecord(value)) {
    for (const key of ['message', 'msg', 'error']) {
      const message = messageFromDetail(value[key]);
      if (message !== undefined) {
        return message;
      }
    }
  }
  return undefined;
}

/** The login field a FastAPI-style `loc` names, if it names one. */
function fieldFromLocation(location: unknown): LoginField | undefined {
  const segments: readonly unknown[] = Array.isArray(location) ? location : [location];
  for (const segment of segments) {
    if (isLoginField(segment)) {
      return segment;
    }
  }
  return undefined;
}

/**
 * Read a `422`'s `details` back onto the two fields this screen renders.
 *
 * The envelope types `details` as an open object, so three shapes are accepted
 * without guessing: a field-to-message map (`{email: "…"}`), that map under
 * `fields` (`{fields: {email: "…"}}`), and a FastAPI-style loc/msg list
 * (`{errors: [{loc: ["body", "email"], msg: "…"}]}`). Anything that names no
 * field this screen shows is ignored, and the caller then falls back to the
 * envelope's message rather than dropping the server's text.
 */
function fieldErrorsFromDetails(details: Record<string, unknown> | null): FieldErrors {
  if (details === null) {
    return {};
  }
  const found: Partial<Record<LoginField, string>> = {};
  const keep = (field: LoginField, message: string | undefined): void => {
    if (message !== undefined && found[field] === undefined) {
      found[field] = message;
    }
  };

  const nested = details['fields'];
  const maps: readonly Record<string, unknown>[] = isRecord(nested) ? [details, nested] : [details];
  for (const map of maps) {
    for (const field of LOGIN_FIELDS) {
      keep(field, messageFromDetail(map[field]));
    }
  }

  const errors = details['errors'];
  if (Array.isArray(errors)) {
    const entries: readonly unknown[] = errors;
    for (const entry of entries) {
      if (!isRecord(entry)) {
        continue;
      }
      const message = messageFromDetail(entry['msg'] ?? entry['message']);
      const field = fieldFromLocation(entry['loc']);
      if (message !== undefined && field !== undefined) {
        keep(field, message);
      }
    }
  }

  const mapped: { email?: string; password?: string } = {};
  if (found.email !== undefined) {
    mapped.email = found.email;
  }
  if (found.password !== undefined) {
    mapped.password = found.password;
  }
  return mapped;
}

/**
 * The sentence to show for a failure: the envelope's message, or its stable
 * code when the message is blank, so a failure is never rendered as nothing.
 */
function messageOf(error: ApiRequestError): string {
  const message = error.message.trim();
  return message === '' ? error.code : message;
}

/* ============================================================================
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

/**
 * The whole screen: the page's dark background, with the sign-in column
 * centred in it. There is no sidebar and no shell around it, because `/login`
 * is a public route (plan 0.7.5).
 */
const SCREEN_STYLE: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  minBlockSize: '100%',
  paddingBlock: space[6],
  paddingInline: space[4],
  backgroundColor: colors.bg,
  color: colors.text,
  fontFamily: fonts.body,
};

/**
 * DESIGN_SYSTEM_GAP: theme.ts exports no layout-width token, so the sign-in
 * column is bounded by composing the largest spacing step — seven of it — rather
 * than writing a length literal here. It keeps the card readable on a wide
 * monitor and full width on a phone.
 */
const COLUMN_STYLE: CSSProperties = {
  inlineSize: '100%',
  maxInlineSize: `calc(${space[8]} * 7)`,
  minInlineSize: 0,
};

/** The card's body: the notice, the two fields and the action, one column apart. */
const FORM_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minInlineSize: 0,
};

/**
 * `Card` renders a caller-supplied heading element untouched, so the screen
 * passes an `<h1>`: the page has exactly one heading and no level is skipped
 * above the panels the dashboard shell renders later.
 */
const TITLE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.lg,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * LoginPage
 * ========================================================================== */

/** Props of {@link LoginNotice}. */
interface LoginNoticeProps {
  readonly notice: FormError | null;
  readonly onRetry: () => void;
}

/**
 * The form-level notice, or nothing. `StateMessage` gives an error its
 * `role="alert"` live region, so the outcome is announced as well as drawn; the
 * retry action is offered only where retrying is what the operator can do — an
 * unreachable control plane, or a session that could not be resolved — never a
 * refused credential.
 */
function LoginNotice({ notice, onRetry }: LoginNoticeProps): ReactElement | null {
  if (notice === null) {
    return null;
  }
  if (notice.retryable) {
    return <StateMessage kind="error" message={notice.text} onRetry={onRetry} />;
  }
  return <StateMessage kind="error" message={notice.text} />;
}

/**
 * The public `/login` screen (plan 0.7.5). It takes no props: the route renders
 * it directly, and its only input is the `next` query parameter it sanitises.
 */
export function LoginPage(): ReactElement {
  const { status, login, lastError } = useAuth();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const target = sanitiseNextTarget(searchParams.get('next'));

  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [formError, setFormError] = useState<FormError | null>(null);
  // Whether this screen has taken the notice over: from the first submit on,
  // the sign-in attempt's own outcome is what the operator is answering, so the
  // session store's `lastError` — which `login` also writes — stays out of the
  // way (see `sessionNotice` below).
  const [loginAttempted, setLoginAttempted] = useState(false);
  const [fieldErrors, setFieldErrors] = useState<FieldErrors>({});
  // Remaining seconds of a 429 wait; `0` means there is no wait. It is a
  // number rather than a nullable flag so the countdown and the "is the button
  // usable" question read the same value.
  const [rateLimitSeconds, setRateLimitSeconds] = useState(0);
  const passwordRef = useRef<HTMLInputElement>(null);

  const waiting = rateLimitSeconds > 0;

  // The countdown a throttled login shows. One interval runs while a wait is
  // active and nothing runs otherwise; the cleanup clears it when the wait ends
  // and when the screen unmounts, so no timer outlives the form it belongs to.
  useEffect(() => {
    if (!waiting) {
      return undefined;
    }
    const id = setInterval(() => {
      setRateLimitSeconds((current) => (current > 1 ? current - 1 : 0));
    }, 1000);
    return () => {
      clearInterval(id);
    };
  }, [waiting]);

  // A signed-in user who opens `/login` deliberately — a stale bookmark, a
  // shared tab — goes straight on to the sanitised target. `replace` keeps the
  // form out of the history, so Back never returns to it.
  useEffect(() => {
    if (status === 'authenticated') {
      void navigate(target, { replace: true });
    }
  }, [status, target, navigate]);

  // Classify the failure `useAuth().login` re-threw. The hook keeps the API
  // client's error intact, so the status, the envelope's details and the 429
  // wait are all still readable here.
  const applyFailure = (error: unknown): void => {
    if (error instanceof ApiRequestError) {
      if (error.status === 0 || error.code === 'network_error') {
        // `api/client.ts` normalises a request that never reached the server —
        // DNS, offline, CORS — onto this status, so it is the same unreachable
        // state as a rejection that is not the client's error at all.
        setFormError({ text: UNREACHABLE_MESSAGE, retryable: true });
        return;
      }
      if (error.status === 429) {
        const retryAfter = error.retryAfterSeconds;
        if (retryAfter === null) {
          // No usable `Retry-After`: fall back to the minute the login limit
          // names (plan 0.7.3) and still show the wait.
          setRateLimitSeconds(RATE_LIMIT_FALLBACK_SECONDS);
          return;
        }
        if (retryAfter > 0) {
          setRateLimitSeconds(retryAfter);
          return;
        }
        // `Retry-After: 0` asks for an immediate retry: no countdown, and the
        // server's own sentence stands.
        setFormError({ text: messageOf(error), retryable: false });
        return;
      }
      if (error.status === 401) {
        // Verbatim from the server. An unknown address, a wrong password and a
        // deactivated account all produce this one sentence, so the form never
        // reveals whether an account exists (plan 0.7.3).
        const message = error.message.trim();
        setFormError({
          text: message === '' ? INVALID_CREDENTIALS_MESSAGE : error.message,
          retryable: false,
        });
        return;
      }
      if (error.status === 422) {
        const mapped = fieldErrorsFromDetails(error.details);
        if (mapped.email !== undefined || mapped.password !== undefined) {
          setFieldErrors(mapped);
          return;
        }
        // `details` named no field this screen renders; the envelope's message
        // still reaches the operator instead of being dropped.
        setFormError({ text: messageOf(error), retryable: false });
        return;
      }
      setFormError({ text: messageOf(error), retryable: false });
      return;
    }
    // A rejection that is not the API client's error: a fetch that threw before
    // the client could classify it, or anything unexpected. It is reported with
    // the retry action, never swallowed.
    setFormError({ text: UNREACHABLE_MESSAGE, retryable: true });
  };

  const submit = async (): Promise<void> => {
    // The double-submit guard lives here rather than on the button alone: the
    // Enter path on either input reaches this function without touching it.
    if (submitting || waiting) {
      return;
    }
    const emailValue = email.trim();
    const passwordValue = password;

    setSubmitting(true);
    setLoginAttempted(true);
    // No credential stays in component state past the submit: the password is
    // cleared synchronously, before the request is awaited. The email is kept —
    // it is not a secret, and retyping it after a typo'd password is friction
    // the plan's "minimum friction" goal forbids (plan 0.7.5).
    setPassword('');
    setFormError(null);
    setFieldErrors({});

    try {
      await login(emailValue, passwordValue);
      // `replace` so Back does not return to the form once the session exists.
      // The token is `useAuth`'s alone; this screen never touches it.
      void navigate(target, { replace: true });
    } catch (error) {
      applyFailure(error);
    } finally {
      setSubmitting(false);
    }
  };

  // The keyboard path a native form element would otherwise provide. Enter in
  // either field submits; the guards inside `submit` keep it inert while a
  // request is in flight or a 429 countdown is running.
  const handleKeyDown = (event: KeyboardEvent<HTMLInputElement>): void => {
    if (event.key !== 'Enter') {
      return;
    }
    event.preventDefault();
    void submit();
  };

  const handleEmailChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setEmail(event.target.value);
  };

  const handlePasswordChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setPassword(event.target.value);
  };

  // Clears the unreachable notice and puts the operator back on the password
  // field — the credential that was cleared at submit — so they can type it and
  // press Enter without reaching for the pointer.
  const handleRetry = (): void => {
    setFormError(null);
    passwordRef.current?.focus();
  };

  // Retries the session's own bootstrap — the request that failed before this
  // screen was reached. `bootstrapAuth` re-runs the `POST /auth/refresh`
  // exchange (plan 0.7.3) and shares one in-flight request, so a second press
  // sends nothing extra. A control plane that has recovered signs the operator
  // straight in and the effect above redirects to the target; a refused
  // credential clears `lastError` in the store, so the notice goes away instead
  // of outliving the fault it named.
  const handleBootstrapRetry = (): void => {
    void bootstrapAuth();
  };

  if (status === 'authenticated') {
    // The redirect above runs in an effect; until it lands this is what the
    // screen shows, so a signed-in operator never meets a credential prompt.
    return (
      <main style={SCREEN_STYLE}>
        <div style={COLUMN_STYLE}>
          <StateMessage kind="loading" message={REDIRECT_MESSAGE} />
        </div>
      </main>
    );
  }

  // The session store's own fault: a cold-start bootstrap that could not reach
  // the control plane, or a live session that ended. `RequireAuth` sends every
  // anonymous visitor to this route and the shell that otherwise paints that
  // sentence is not mounted, so this screen is where it becomes visible
  // (plan 0.14.1). The wording is the store's own — never a token, a payload or
  // a URL — and the retry re-runs the bootstrap that failed. From the first
  // sign-in attempt on it stays out of the way, because `useAuth().login`
  // records the very same failure in `lastError` that `applyFailure` maps onto
  // the notice or the field: the message must not be painted twice, nor
  // outlive the countdown or the retry that cleared it.
  const sessionNotice: FormError | null =
    loginAttempted || lastError === null || lastError === ''
      ? null
      : { text: lastError, retryable: true };

  // The countdown takes the place of any earlier notice while it runs: the wait
  // is what the operator can act on, and it clears itself at zero.
  const formNotice: FormError | null = waiting
    ? { text: rateLimitMessage(rateLimitSeconds), retryable: false }
    : formError;

  const notice: FormError | null = formNotice ?? sessionNotice;

  // A form-level notice is the sign-in attempt's own outcome, so its retry is
  // the one that clears it and refocuses the password field; the session's
  // notice is retried by asking the store to resolve the session again.
  const retryNotice = formNotice === null ? handleBootstrapRetry : handleRetry;

  return (
    <main style={SCREEN_STYLE}>
      <div style={COLUMN_STYLE}>
        <Card title={<h1 style={TITLE_STYLE}>{TITLE}</h1>}>
          <div style={FORM_STYLE} aria-busy={submitting ? true : undefined}>
            <LoginNotice notice={notice} onRetry={retryNotice} />
            {/*
              No native form element wraps these controls — the primitives own
              every input and button — so the requirement is carried the way
              `Field` wires it: the `required` marker beside the label plus the
              rule `Field` hands its control, and Enter handled on both inputs.
            */}
            <Field label={EMAIL_LABEL} required error={fieldErrors.email}>
              <TextInput
                name="email"
                type="email"
                autoComplete="username"
                autoFocus
                value={email}
                onChange={handleEmailChange}
                onKeyDown={handleKeyDown}
              />
            </Field>
            <Field label={PASSWORD_LABEL} required error={fieldErrors.password}>
              <TextInput
                ref={passwordRef}
                name="password"
                type="password"
                autoComplete="current-password"
                value={password}
                onChange={handlePasswordChange}
                onKeyDown={handleKeyDown}
              />
            </Field>
            <Button
              type="button"
              variant="primary"
              loading={submitting}
              disabled={submitting || waiting}
              onClick={() => {
                void submit();
              }}
            >
              {SUBMIT_LABEL}
            </Button>
          </div>
        </Card>
      </div>
    </main>
  );
}

/**
 * Default export alongside the named one: the folder's screens and primitives
 * are named exports, and a default import resolves to the same component.
 */
export default LoginPage;
