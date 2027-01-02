/**
 * SPA entry point for the Fleetview dashboard (plan 0.8.2).
 *
 * `frontend/index.html` loads this module as `/src/main.tsx` and provides the `#root`
 * element it mounts into. The design-layer stylesheet is imported once here rather than
 * linked from the document, so the SPA responses stay CSP-clean with nothing inlined
 * (plan 0.14.2).
 *
 * Everything below the mount point — the query cache, the error boundary, the router and
 * the route table — belongs to `src/App.tsx` and `src/router.tsx` (plan 0.7.5, 0.8.1),
 * so this file does nothing but find the element and start the application. The missing
 * `#root` guard stays here rather than in the app: an entry document without the mount
 * point is a broken document, and failing loudly is better than rendering nothing.
 */
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';

import './styles/tokens.css';
import App from './App';

const container = document.getElementById('root');
if (container === null) {
  throw new Error('The entry document must provide a #root element for the dashboard to mount into.');
}

createRoot(container).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
