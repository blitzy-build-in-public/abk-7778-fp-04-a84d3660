/**
 * SPA entry point for the Fleetview dashboard (plan 0.8.2).
 *
 * `frontend/index.html` loads this module as `/src/main.tsx` and provides the `#root`
 * element it mounts into. The design-layer stylesheet is imported once here rather than
 * linked from the document, so the SPA responses stay CSP-clean with nothing inlined
 * (plan 0.14.2).
 *
 * Providers, the router and the error boundary belong to `src/App.tsx` (plan 0.7.5),
 * which is not in this tree yet: until it lands, the entry mounts the loading surface
 * through the `StateMessage` primitive so a built bundle renders a real state rather than
 * a blank document.
 */
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';

import { StateMessage } from './components/ui/StateMessage';
import './styles/tokens.css';

const container = document.getElementById('root');
if (container === null) {
  throw new Error('The entry document must provide a #root element for the dashboard to mount into.');
}

createRoot(container).render(
  <StrictMode>
    <StateMessage kind="loading" />
  </StrictMode>,
);
