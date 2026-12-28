/**
 * Behavioural tests for the pull-image form (`ImagePullForm.tsx`) — the
 * verdict it reaches on the daemon's progress stream (AAP 0.7.3, 0.7.5, 0.10.2
 * feature 3, 0.14.1 and 0.14.2).
 *
 * The form's whole worth is the verdict it tells the operator, and the frame
 * model it reads (`backend/app/schemas/containers.py::ImagePullFrame`, mirrored
 * by `api/types.ts`) guarantees exactly one terminal `done` or `error` per
 * stream. So what is pinned here is the form's behaviour for each way a stream
 * can end:
 *
 * 1. Progress frames followed by `done` carrying a `sha256:` digest — the
 *    success line, the success Toast and the `onPulled` callback, all three
 *    naming the reference and the digest the daemon resolved.
 * 2. Progress frames and nothing after them — the case a proxy or a dying
 *    server produces. `streamNdjson` resolves when a body ends, so success can
 *    never be inferred from the body ending: the form must show the failure
 *    sentence in its `role="alert"` state, raise no Toast and leave `onPulled`
 *    uncalled, because it would otherwise hand the parent an image that may not
 *    be on the host.
 * 3. An `error` frame — the daemon's own message, and no success line.
 * 4. A `done` frame with no digest — `digest not reported` rather than an
 *    invented digest.
 *
 * Every case also asserts the request the form actually sent, and that a
 * reference the grammar refuses never leaves the browser.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, no route entry and no handler table outlives it. The stub builds a
 * real `Response`, so `streamNdjson`'s own reader runs; nothing below the
 * constants is written at module scope, nothing reaches the network, and the
 * clock is never read. The cases run on real timers so Testing Library's
 * `waitFor` settles on the component's own effects, the convention
 * `components/ui/Modal.test.tsx` records.
 */
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub } from '../../test/render';
import { ImagePullForm, REFERENCE_HINT } from './ImagePullForm';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the form pulls onto: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The handler key and the path pattern the pull endpoint answers on (AAP 0.7.3). */
const PULL_HANDLER_KEY = 'POST /api/v1/hosts/:id/images/pull';
const PULL_PATH_PATTERN = '/api/v1/hosts/:id/images/pull';

/** The label of the form's one control and of its submit primitive. */
const INPUT_LABEL = 'Image reference';
const SUBMIT_LABEL = 'Pull image';

/** A reference that passes the grammar and both host-side gates' pattern. */
const REFERENCE = 'nginx:1.27';

/** A second reference, so a case can prove the verdict names the one submitted. */
const OTHER_REFERENCE = 'redis:7.4-alpine';

/** A resolved digest as the daemon prints it: `sha256:` and 64 lowercase hex. */
const DIGEST = `sha256:${'a'.repeat(64)}`;

/** The sentence the form shows when the stream ended with no terminal frame. */
const INCOMPLETE_STREAM_SENTENCE = 'The pull stream ended before the daemon reported a result.';

/** The daemon's own refusal, as the `error` frame carries it. */
const DAEMON_ERROR = 'manifest unknown: manifest tagged by nginx:1.27-not-there is not found';

/** The value the grammar refuses: uppercase and a space appear in neither half. */
const INVALID_REFERENCE = 'Not A Reference';

/** The field sentence a reference the grammar refuses earns (AAP 0.4.3). */
const REFERENCE_RULE_SENTENCE = `Use ${REFERENCE_HINT}.`;

/** The progress frames a pull of a multi-layer image emits before its verdict. */
const PROGRESS_FRAMES: readonly unknown[] = [
  { type: 'progress', id: '7f9c1a2b', status: 'Pulling fs layer' },
  { type: 'progress', id: '7f9c1a2b', status: 'Downloading', progress: '[====>    ] 1.2MB/2.4MB' },
  { type: 'progress', id: '7f9c1a2b', status: 'Extracting', progress: '[========>] 2.1MB/2.4MB' },
];

/** The signature of the `onPulled` prop the form calls on a confirmed pull. */
type PullCallback = (reference: string, digest: string | null) => void;

/* ============================================================================
 * Harness
 * ========================================================================== */

/** The fetch double and the callback spy one case holds. */
interface PullHarness {
  readonly stub: FetchStub;
  readonly onPulled: Mock<PullCallback>;
}

afterEach(() => {
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a later
  // case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/**
 * Renders the form for `HOST_ID` over a pull stream answering `frames` and
 * returns the fetch double and the callback spy; the case then types a
 * reference and activates submit with `submit`.
 */
function mountPullForm(frames: readonly unknown[]): PullHarness {
  const stub = createFetchStub({ [PULL_HANDLER_KEY]: () => ({ ndjson: frames }) });
  stub.install();
  const onPulled = vi.fn<PullCallback>();
  renderWithProviders(<ImagePullForm hostId={HOST_ID} onPulled={onPulled} />);
  return { stub, onPulled };
}

/** Types `reference` into the form's field and activates its submit primitive. */
function submit(reference: string): void {
  fireEvent.change(screen.getByLabelText(INPUT_LABEL), { target: { value: reference } });
  fireEvent.click(screen.getByRole('button', { name: SUBMIT_LABEL }));
}

/** Asserts the form sent exactly one pull request, carrying `reference`. */
function expectOnePullRequest(stub: FetchStub, reference: string): void {
  const calls = stub.callsFor('POST', PULL_PATH_PATTERN);
  expect(calls).toHaveLength(1);
  expect(calls[0]?.body).toEqual({ reference });
  expect(stub.calls).toHaveLength(1);
}

/* ============================================================================
 * Terminal-frame verdicts
 * ========================================================================== */

describe('ImagePullForm: the terminal frame decides the verdict', () => {
  it('reports a confirmed pull with its digest, raises the success Toast and calls onPulled', async () => {
    const { stub, onPulled } = mountPullForm([
      ...PROGRESS_FRAMES,
      { type: 'done', digest: DIGEST },
    ]);

    submit(REFERENCE);

    // The Toast message is written by the verdict itself, so finding it proves
    // the stream ended and the form settled.
    const toast = await screen.findByText(`Image pulled: ${REFERENCE}`);

    expect(toast).toHaveAttribute('role', 'status');
    expect(screen.getByRole('status')).toBe(toast);
    expect(screen.getByText(`Image pulled: ${REFERENCE} (${DIGEST})`)).toBeInTheDocument();
    // The progress tail has served its purpose and is gone from the panel.
    expect(screen.queryByRole('log')).toBeNull();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(onPulled).toHaveBeenCalledTimes(1);
    expect(onPulled).toHaveBeenCalledWith(REFERENCE, DIGEST);
    expectOnePullRequest(stub, REFERENCE);
  });

  it('reports a stream that ended with neither done nor error as a failure', async () => {
    // The finding's case: a body cut short by a proxy or a server crash carries
    // progress frames and then simply stops.
    const { stub, onPulled } = mountPullForm([...PROGRESS_FRAMES]);

    submit(REFERENCE);

    const alert = await screen.findByRole('alert');

    expect(alert).toHaveTextContent(INCOMPLETE_STREAM_SENTENCE);
    expect(screen.queryByText(/Image pulled/)).toBeNull();
    expect(screen.queryByRole('status')).toBeNull();
    expect(screen.queryByRole('log')).toBeNull();
    expect(onPulled).not.toHaveBeenCalled();
    // The form is usable again, so the operator can retry the unconfirmed pull.
    await waitFor(() => {
      expect(screen.getByRole('button', { name: SUBMIT_LABEL })).toBeEnabled();
    });
    expectOnePullRequest(stub, REFERENCE);
  });

  it("renders the daemon's own message for an error frame and no success line", async () => {
    const { stub, onPulled } = mountPullForm([
      ...PROGRESS_FRAMES,
      { type: 'error', error: DAEMON_ERROR },
    ]);

    submit(OTHER_REFERENCE);

    const alert = await screen.findByRole('alert');

    expect(alert).toHaveTextContent(DAEMON_ERROR);
    expect(screen.queryByText(/Image pulled/)).toBeNull();
    expect(screen.queryByRole('status')).toBeNull();
    expect(onPulled).not.toHaveBeenCalled();
    await waitFor(() => {
      expect(screen.queryByRole('log')).toBeNull();
    });
    expectOnePullRequest(stub, OTHER_REFERENCE);
  });

  it('says digest not reported when the done frame carried none', async () => {
    const { stub, onPulled } = mountPullForm([...PROGRESS_FRAMES, { type: 'done' }]);

    submit(REFERENCE);

    const toast = await screen.findByText(`Image pulled: ${REFERENCE}`);

    expect(toast).toHaveAttribute('role', 'status');
    expect(
      screen.getByText(`Image pulled: ${REFERENCE} — digest not reported`),
    ).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(onPulled).toHaveBeenCalledTimes(1);
    expect(onPulled).toHaveBeenCalledWith(REFERENCE, null);
    expectOnePullRequest(stub, REFERENCE);
  });

  it('refuses a reference the grammar rejects without making a request', () => {
    const { stub, onPulled } = mountPullForm([]);

    submit(INVALID_REFERENCE);

    // The message renders in the field's own `role="alert"` paragraph, so the
    // refusal reaches assistive technology while focus stays on the control.
    expect(screen.getByRole('alert')).toHaveTextContent(REFERENCE_RULE_SENTENCE);
    expect(stub.calls).toHaveLength(0);
    expect(screen.queryByText(/Image pulled/)).toBeNull();
    expect(onPulled).not.toHaveBeenCalled();
  });
});
