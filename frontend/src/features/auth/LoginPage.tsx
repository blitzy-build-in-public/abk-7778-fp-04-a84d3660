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
 * - There is no raw input in this file: the two fields are `Field` +
 *   `TextInput`, the action is `Button` and every outcome is `StateMessage` or
 *   the compact alert panel below, all inside one `Card`. A native `<form>`
 *   wraps the controls, so Enter submits through the browser's own implicit
 *   submission, password managers and assistive technology meet the credential
 *   pair as one form, and the submit is inert while a request is in flight or a
 *   429 countdown is running. `noValidate` keeps the browser from painting its
 *   own bubbles: the field messages below are the product's copy.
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
import type { CSSProperties, ChangeEvent, FormEvent, ReactElement } from 'react';
import { useNavigate, useSearchParams } from 'react-router';

import { ApiRequestError } from '../../api/client';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { bootstrapAuth, useAuth } from '../../hooks/useAuth';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  space,
} from '../../theme';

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

/**
 * Field copy for a value the form cannot send. The server's validator wording
 * ("Value error, not a valid email address: An email address must have an
 * @-sign.", "String should have at least 1 character") describes pydantic's
 * schema rather than what the operator has to do, so the screen never renders
 * it: these sentences are the product's own, chosen from the value submitted.
 */
const EMAIL_REQUIRED_MESSAGE = 'Enter your email.';
const EMAIL_INVALID_MESSAGE = 'Enter a valid email address.';
const PASSWORD_REQUIRED_MESSAGE = 'Enter your password.';
const PASSWORD_TOO_LONG_MESSAGE = 'Password must be 256 characters or fewer.';

/**
 * The server's own password ceiling (`LoginRequest.password`, max_length 256,
 * backend/app/schemas/auth.py); the screen mirrors it so an over-long value is
 * refused before the request leaves the browser.
 */
const PASSWORD_MAX_LENGTH = 256;

/**
 * Last-resort sentence for a `422` whose `details` name no field this screen
 * renders: the refusal is still shown, in designed copy instead of the
 * envelope's "the request failed validation".
 */
const VALIDATION_FALLBACK_MESSAGE = 'Check your email and password and try again.';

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
 * object carrying the text under `message`, `msg` or `error`. Only the presence
 * of a message matters now: the text is used to tell which field the server
 * refused, and the row the operator reads is the designed copy
 * {@link designedFieldErrors} selects, never the validator's own sentence.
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
 * field this screen shows is ignored, and the caller then shows its own
 * form-level sentence rather than the envelope's validator text.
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
 * Whether a value is shaped like an email address at all: text, one `@`, and
 * text after it. The server's `EmailAddress` check stays the authority — this
 * only refuses what no server would accept, so the operator reads the sentence
 * without waiting a round trip for it.
 */
function looksLikeEmail(value: string): boolean {
  const at = value.indexOf('@');
  if (at <= 0 || at === value.length - 1) {
    return false;
  }
  return value.indexOf('@', at + 1) === -1;
}

/**
 * The designed copy for the values this screen refuses before sending: a blank
 * email or password, an email with no address shape, and a password past the
 * server's ceiling. Every other refusal is the server's to make.
 */
function loginFieldErrors(emailValue: string, passwordValue: string): FieldErrors {
  const errors: { email?: string; password?: string } = {};
  if (emailValue === '') {
    errors.email = EMAIL_REQUIRED_MESSAGE;
  } else if (!looksLikeEmail(emailValue)) {
    errors.email = EMAIL_INVALID_MESSAGE;
  }
  if (passwordValue === '') {
    errors.password = PASSWORD_REQUIRED_MESSAGE;
  } else if (passwordValue.length > PASSWORD_MAX_LENGTH) {
    errors.password = PASSWORD_TOO_LONG_MESSAGE;
  }
  return errors;
}

/**
 * The designed copy for the fields a `422` named. `cited` says which fields the
 * server refused; which sentence each field gets depends on the value that was
 * submitted, so a blank field always reads "Enter your …" and a refused value
 * reads what is wrong with it. The server's own sentence is never rendered.
 */
function designedFieldErrors(
  cited: FieldErrors,
  emailValue: string,
  passwordValue: string,
): FieldErrors {
  const errors: { email?: string; password?: string } = {};
  if (cited.email !== undefined) {
    errors.email = emailValue === '' ? EMAIL_REQUIRED_MESSAGE : EMAIL_INVALID_MESSAGE;
  }
  if (cited.password !== undefined) {
    errors.password = passwordValue === '' ? PASSWORD_REQUIRED_MESSAGE : PASSWORD_TOO_LONG_MESSAGE;
  }
  return errors;
}

/** The first field of the pair that carries a message, so focus can reach it. */
function firstInvalidField(errors: FieldErrors): LoginField | undefined {
  if (errors.email !== undefined) {
    return 'email';
  }
  if (errors.password !== undefined) {
    return 'password';
  }
  return undefined;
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
 * The alert panel a refused sign-in paints in place of a `StateMessage`: a
 * `control` well ringed in the critical token with the readable critical text
 * tone, so the failure reads as distinct from the `surface` card it sits in
 * without the state message's centred box and full-step padding. Every value is
 * a `theme.ts` token (plan 0.6.5); `control` carries `criticalText` at 7.29:1.
 */
const ALERT_STYLE: CSSProperties = {
  margin: 0,
  paddingBlock: space[2],
  paddingInline: space[3],
  backgroundColor: colors.control,
  color: colors.criticalText,
  border: `${borderWidth} solid ${colors.critical}`,
  borderRadius: radii.sm,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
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
 * The form-level notice, or nothing. Either form carries `role="alert"`, so the
 * outcome is announced as well as drawn. A retryable notice — an unreachable
 * control plane, or a session that could not be resolved — is a `StateMessage`
 * with the retry action; a refused sign-in is the compact alert panel, which is
 * bordered in the critical token and left-aligned so it reads as the answer to
 * this form rather than as a page of its own.
 */
function LoginNotice({ notice, onRetry }: LoginNoticeProps): ReactElement | null {
  if (notice === null) {
    return null;
  }
  if (notice.retryable) {
    return <StateMessage kind="error" message={notice.text} onRetry={onRetry} />;
  }
  return (
    <p role="alert" style={ALERT_STYLE}>
      {notice.text}
    </p>
  );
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
  const emailRef = useRef<HTMLInputElement>(null);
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

  // Moves focus to the first field carrying a message, so a keyboard or
  // screen-reader operator lands on the control that needs fixing and its
  // `aria-describedby` message is read with it.
  const focusField = (field: LoginField): void => {
    if (field === 'email') {
      emailRef.current?.focus();
      return;
    }
    passwordRef.current?.focus();
  };

  // Classify the failure `useAuth().login` re-threw. The hook keeps the API
  // client's error intact, so the status, the envelope's details and the 429
  // wait are all still readable here. `submitted` is the pair of values the
  // attempt carried, which selects the field copy: the server's validator
  // wording is never rendered (see `designedFieldErrors`).
  const applyFailure = (
    error: unknown,
    submitted: { readonly email: string; readonly password: string },
  ): void => {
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
        const cited = fieldErrorsFromDetails(error.details);
        const designed = designedFieldErrors(cited, submitted.email, submitted.password);
        const firstInvalid = firstInvalidField(designed);
        if (firstInvalid !== undefined) {
          setFieldErrors(designed);
          focusField(firstInvalid);
          return;
        }
        // `details` named no field this screen renders: the refusal still
        // reaches the operator, in the screen's own words rather than the
        // envelope's "the request failed validation".
        setFormError({ text: VALIDATION_FALLBACK_MESSAGE, retryable: false });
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
    // form's own submit on Enter reaches this function without touching it.
    if (submitting || waiting) {
      return;
    }
    const emailValue = email.trim();
    const passwordValue = password;

    // A value the screen can refuse itself never reaches the server: the
    // operator reads the product's copy instead of pydantic's and no request is
    // spent on it.
    const invalid = loginFieldErrors(emailValue, passwordValue);
    const invalidField = firstInvalidField(invalid);
    if (invalidField !== undefined) {
      setLoginAttempted(true);
      setFormError(null);
      setFieldErrors(invalid);
      focusField(invalidField);
      return;
    }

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
      applyFailure(error, { email: emailValue, password: passwordValue });
    } finally {
      setSubmitting(false);
    }
  };

  // The form's own submit path: the action is `type="submit"`, so a click and
  // the browser's implicit submission on Enter both land here. The guards
  // inside `submit` keep it inert while a request is in flight or a 429
  // countdown is running.
  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  // Editing either field retires the outcome of the attempt that named it: the
  // refused-credentials panel and that field's message describe the values that
  // were submitted, so neither may outlive the first keystroke that changes
  // them. A retryable notice stays — its Retry action is what clears it — and
  // the 429 countdown is left alone, because the wait is the server's and ends
  // at zero.
  const clearStaleFeedback = (field: LoginField): void => {
    setFormError((current) => (current !== null && !current.retryable ? null : current));
    setFieldErrors((current) => {
      if (current[field] === undefined) {
        return current;
      }
      const next: { email?: string; password?: string } = { ...current };
      delete next[field];
      return next;
    });
  };

  const handleEmailChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setEmail(event.target.value);
    clearStaleFeedback('email');
  };

  const handlePasswordChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setPassword(event.target.value);
    clearStaleFeedback('password');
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
          {/*
            The credential pair sits in a real `<form>`: the browser's implicit
            submission on Enter is the submit path, a password manager meets the
            two fields as one login form, and Chrome no longer reports the
            password field as stray. `noValidate` leaves the messages to the
            screen — the field rows below are the product's copy, not the
            browser's bubbles. `Field` still marks both controls required, so
            the requirement is carried by semantics.
          */}
          <form
            style={FORM_STYLE}
            aria-busy={submitting ? true : undefined}
            onSubmit={handleSubmit}
            noValidate
          >
            <LoginNotice notice={notice} onRetry={retryNotice} />
            <Field label={EMAIL_LABEL} required error={fieldErrors.email}>
              <TextInput
                ref={emailRef}
                name="email"
                type="email"
                autoComplete="username"
                autoFocus
                value={email}
                onChange={handleEmailChange}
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
              />
            </Field>
            <Button
              type="submit"
              variant="primary"
              loading={submitting}
              disabled={submitting || waiting}
            >
              {SUBMIT_LABEL}
            </Button>
          </form>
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
