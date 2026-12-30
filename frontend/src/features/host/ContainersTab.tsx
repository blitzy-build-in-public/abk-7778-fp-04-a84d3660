/**
 * ContainersTab — the `containers` child route of `/hosts/:id`: one host's
 * container inventory, its allowlisted lifecycle controls, the image pull and
 * the container log drawer (plan 0.7.5 "Host detail → Containers", 0.10.2
 * feature 3, plan 0.4.3).
 *
 * The tab is the route's composition point and nothing more. The whole of the
 * surface — `GET /api/v1/hosts/{id}/containers?all=true` through
 * `ContainerList`, the per-row `ContainerActions` (with its `ConfirmDialog`,
 * its `RoleGate` and its audit toast), the operator-gated `ImagePullForm` and
 * the `ContainerLogDrawer` over
 * `WS /api/v1/hosts/{id}/containers/{cid}/logs` — is mounted by
 * `ContainerList`, which takes the host as a prop. This file therefore resolves
 * `:id`, states the one condition `ContainerList` cannot see (an address with
 * no host at all), and mounts the sibling exactly once.
 *
 * Why the tab does not mount the lifecycle panel, the pull card or the drawer a
 * second time: `ContainerList` owns every one of them for this host. A second
 * `ContainerActions` would offer two sets of verbs for one container, a second
 * `ImagePullForm` would declare a second job for one host, and a second
 * `ContainerLogDrawer` would open a second ticket and a second WebSocket for
 * the same container's log stream (plan 0.4.5, 0.7.3). The two pieces of UI
 * state the surface needs — which container's actions are shown and which
 * container's logs are open — live with the component that owns the socket.
 * Plan 0.9.2 exposes no container detail route, so there is nothing for this
 * file to select that the list does not already carry.
 *
 * The gap this tab states is its own: an address that names no host renders
 * `StateMessage` rather than asking the control plane for the containers of an
 * empty id. Loading, empty, failure and the `runtime unavailable` distinction
 * between a missing agent channel and an unreachable Docker daemon are
 * `ContainerList`'s states (plan 0.7.5) and are not repeated here. The operator
 * role gate on every mutating control stays with the siblings that render those
 * controls (plan 0.7.3): a viewer still reads the inventory, because listing
 * containers is viewer+.
 *
 * No control outside the seven allowlisted daemon operations — list, inspect,
 * logs, start, stop, restart and pull (plan 0.4.3) — is offered anywhere on this
 * route, and this file adds none: it renders no control of its own at all. It
 * fetches nothing, opens no socket, mints no ticket and holds no server state,
 * so the hosts, containers and stream data on screen remain TanStack Query's
 * and the sibling's (plan 0.14.1). Its only styling is `StateMessage`'s, so it
 * carries no colour, spacing, radius or font value of its own (plan 0.6.5).
 */
import type { ReactElement } from 'react';
import { useParams } from 'react-router';

import { StateMessage } from '../../components/ui/StateMessage';
import { ContainerList } from '../containers/ContainerList';

/** Shown when the route carries no host id: there is no host to scope the surface to. */
const NO_HOST_MESSAGE = 'No host selected.';

/**
 * The `/hosts/:id/containers` route element: the host's container surface,
 * scoped to the id in the address.
 */
export function ContainersTab(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = typeof id === 'string' ? id : '';

  if (hostId === '') {
    return <StateMessage kind="error" message={NO_HOST_MESSAGE} />;
  }

  return <ContainerList hostId={hostId} />;
}

/**
 * Default export alongside the named one, so the route table resolves either
 * import form.
 */
export default ContainersTab;
