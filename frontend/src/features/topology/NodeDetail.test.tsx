/**
 * Focus behaviour of the topology node-detail panel (finding
 * vis-F36-topology-graph-not-keyboard, AAP 0.6.5, 0.7.5).
 *
 * The canvas and the node list can both open a node's detail, and the operator
 * reaches them from the keyboard: opening a node must move focus into the
 * panel rather than leave it on the row that opened it, Escape must dismiss the
 * panel through the same close handler the Close detail button calls without
 * letting the key bubble to a screen-level handler, and closing must return
 * focus to the control that opened the panel instead of dropping it onto
 * `document.body`. The managed-host rendering and the external-leaf rendering
 * share `NodeDetailPanel`, so the cases below cover one of each.
 */
import { fireEvent, render, screen } from '@testing-library/react';
import { useState } from 'react';
import type { ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { HostDetailResponse, HostSummary, TopologyNode } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub } from '../../test/render';
import { NodeDetail } from './NodeDetail';

/** A managed host node as the topology snapshot declares it. */
const HOST_NODE: TopologyNode = {
  id: 'host-a',
  kind: 'host',
  label: 'sim-host-a',
  status: 'up',
  ports: [8080],
  stale: false,
};

/** An external leaf: an address a host connected to, with no host record behind it. */
const EXTERNAL_NODE: TopologyNode = {
  id: 'external-1',
  kind: 'external',
  label: '203.0.113.7',
  status: null,
  ports: [443],
  stale: false,
};

/** The accessible name of the panel for a node, as `NodeDetailPanel` labels its region. */
function panelName(node: TopologyNode): string {
  return `Node detail: ${node.label}`;
}

/** The panel region of an open node. */
function panelFor(node: TopologyNode): HTMLElement {
  return screen.getByRole('region', { name: panelName(node) });
}

/** The host row the panel's own read answers with (AAP 0.4.2, 0.7.3). */
const PANEL_HOST: HostSummary = {
  id: HOST_NODE.id,
  name: HOST_NODE.label,
  status: 'up',
  last_report_at: null,
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.4.2',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 0,
  labels: {},
};

/** `GET /api/v1/hosts/:id` as the healthy host answers it. */
const PANEL_HOST_DETAIL: HostDetailResponse = {
  host: PANEL_HOST,
  counts: { open_alerts: 0, services: 2, deployments: 1, log_sources: 1 },
  latest_metrics: {
    collected_at: null,
    cpu_percent: null,
    mem_percent: null,
    disk_percent: null,
    net_recv_bps: null,
    net_sent_bps: null,
  },
};

/** Props of {@link OpenerHarness}: the node the panel opens for and a close observer. */
interface OpenerHarnessProps {
  readonly node: TopologyNode;
  readonly onClose: () => void;
}

/**
 * The smallest screen that opens a node the way the topology page does: one
 * control that opens the detail, and the panel rendered only while it is open.
 */
function OpenerHarness({ node, onClose }: OpenerHarnessProps): ReactElement {
  const [open, setOpen] = useState(false);
  return (
    <div>
      <Button
        variant="secondary"
        size="sm"
        onClick={() => {
          setOpen(true);
        }}
      >
        Open node
      </Button>
      {open ? (
        <NodeDetail
          node={node}
          onClose={() => {
            setOpen(false);
            onClose();
          }}
        />
      ) : null}
    </div>
  );
}

/** The fetch stub the host case installs, so it can be uninstalled after the case. */
let hostStub: FetchStub | null = null;

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
});

afterEach(() => {
  hostStub?.uninstall();
  hostStub = null;
});

describe('NodeDetail focus management', () => {
  it('moves focus into the panel when a node opens and returns it to the opener when it closes', () => {
    const onClose = vi.fn();
    render(<OpenerHarness node={EXTERNAL_NODE} onClose={onClose} />);
    const opener = screen.getByRole('button', { name: 'Open node' });
    opener.focus();

    fireEvent.click(opener);

    const panel = panelFor(EXTERNAL_NODE);
    expect(panel.getAttribute('tabindex')).toBe('-1');
    expect(document.activeElement, 'focus moved into the panel').toBe(panel);

    fireEvent.click(screen.getByRole('button', { name: 'Close detail' }));

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(document.activeElement, 'focus returned to the opener').toBe(opener);
  });

  it('dismisses the panel once when Escape is pressed and lets other keys bubble', () => {
    const onClose = vi.fn();
    const parentKeyDown = vi.fn();
    render(
      <div onKeyDown={parentKeyDown}>
        <NodeDetail node={EXTERNAL_NODE} onClose={onClose} />
      </div>,
    );
    const panel = panelFor(EXTERNAL_NODE);

    // `fireEvent` reports false when the key's default was prevented.
    const escapeNotCancelled = fireEvent.keyDown(panel, { key: 'Escape' });

    expect(escapeNotCancelled, 'Escape default prevented').toBe(false);
    expect(onClose, 'Escape closes the panel once').toHaveBeenCalledTimes(1);
    expect(parentKeyDown, 'Escape does not bubble past the panel').not.toHaveBeenCalled();

    fireEvent.keyDown(panel, { key: 'Enter' });

    expect(onClose, 'a key the panel does not own leaves it open').toHaveBeenCalledTimes(1);
    expect(parentKeyDown, 'a key the panel does not own still bubbles').toHaveBeenCalledTimes(1);
  });

  it('moves focus into the panel for a managed host too', async () => {
    hostStub = createFetchStub({
      'GET /api/v1/hosts/:id': () => ({ body: PANEL_HOST_DETAIL }),
    });
    hostStub.install();
    renderWithProviders(<NodeDetail node={HOST_NODE} onClose={vi.fn()} />);

    const panel = panelFor(HOST_NODE);
    expect(document.activeElement, 'focus moved into the host panel').toBe(panel);

    // The host summary loads into the same panel, which keeps focus.
    expect(await screen.findByRole('link', { name: 'Open host detail' })).toBeInTheDocument();
    expect(document.activeElement, 'focus stays in the panel once the host loads').toBe(panel);
  });
});
