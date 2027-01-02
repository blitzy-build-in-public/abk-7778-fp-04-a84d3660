/**
 * ContainersTab — the `containers` child route of `/hosts/:id`. It resolves
 * `:id` from the address, renders `StateMessage` when the route carries no
 * host id, and otherwise mounts `ContainerList` once, which owns the
 * inventory read, the per-row actions, the pull form and the log drawer.
 *
 * It holds no server state and opens no socket of its own, so the data on
 * screen stays TanStack Query's and the sibling's; every colour, length,
 * radius and font value it shows comes from `StateMessage` or `ContainerList`,
 * none from this file.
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
