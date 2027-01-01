// Vitest environment for the Fleetview dashboard, registered as `setupFiles` in
// vitest.config.ts so it runs once per test worker before any test module. It
// registers the jest-dom matchers on Vitest's expect, unmounts every rendered
// React tree between tests, and fills in the DOM APIs jsdom does not implement.
//
// The module is side-effecting and exports nothing, and it never imports
// application code: the harness has to stay independent of what runs on it.
// Per-test fakes (fetch, WebSocket) live in `./render.tsx` instead.

import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterEach, beforeEach, vi } from 'vitest';

// jsdom has no layout engine, so it can never measure an element. Every resize
// notification reports this one fixed size instead, which makes whatever sizes
// itself from a resize — Recharts' ResponsiveContainer, the terminal's
// fit-on-resize observer — produce the same numbers in every run.
const STUB_VIEWPORT = { width: 1024, height: 512 } as const;

const resizeObserverInstances: StubResizeObserver[] = [];

// Recharts' ResponsiveContainer (components/charts/MetricChart.tsx, FleetBar.tsx,
// Sparkline.tsx) and the fit-on-resize observer in the terminal
// (components/terminal/Terminal.tsx) construct a ResizeObserver. jsdom 31 has
// none, so mounting any of those components would throw.
class StubResizeObserver implements ResizeObserver {
  private readonly callback: ResizeObserverCallback;
  private readonly observed = new Set<Element>();

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
    resizeObserverInstances.push(this);
  }

  observe(target: Element): void {
    this.observed.add(target);
    // Delivered synchronously: a timer here would make the size race with the
    // assertions of the test that mounted the component.
    const entry = {
      target,
      contentRect: {
        width: STUB_VIEWPORT.width,
        height: STUB_VIEWPORT.height,
        top: 0,
        left: 0,
        bottom: STUB_VIEWPORT.height,
        right: STUB_VIEWPORT.width,
        x: 0,
        y: 0,
        toJSON: () => ({}),
      },
    } as unknown as ResizeObserverEntry;
    this.callback([entry], this);
  }

  unobserve(target: Element): void {
    this.observed.delete(target);
  }

  disconnect(): void {
    this.observed.clear();
  }
}

if (typeof globalThis.ResizeObserver === 'undefined') {
  // The stub satisfies the observer contract by behaviour: it implements
  // ResizeObserver and its constructor has the same signature, so no cast is
  // needed once the class is compared structurally.
  globalThis.ResizeObserver = StubResizeObserver;
}

// Recharts 3.11 measures a chart's `ResponsiveContainer` from the element's
// layout size (`clientWidth` / `clientHeight`) and uses ResizeObserver only as
// the signal to measure again (recharts/util/useElementSize). jsdom has no
// layout engine, so both answers are 0 and the chart renders nothing at all —
// the resize notification above alone cannot give it a box. Every element
// therefore reports the same STUB_VIEWPORT box, which is what makes a chart
// that renders nothing a defect in the chart rather than in the harness.
if (typeof HTMLElement !== 'undefined') {
  Object.defineProperty(HTMLElement.prototype, 'clientWidth', {
    configurable: true,
    get(): number {
      return STUB_VIEWPORT.width;
    },
  });
  Object.defineProperty(HTMLElement.prototype, 'clientHeight', {
    configurable: true,
    get(): number {
      return STUB_VIEWPORT.height;
    },
  });
}

// Components ask media queries such as `(prefers-color-scheme: dark)` for
// layout and motion hints. The dashboard is dark-only, so the answer is fixed
// at "does not match" and never reflects the machine running the tests. jsdom
// 31 does ship a matchMedia, but it evaluates viewport queries against its
// default 1024x768 window — `(min-width: 1px)` matches — which would let a
// component's branch depend on a viewport no test set. Probe that and install
// the fixed answer unless the host already answers viewport queries false.
if (typeof window !== 'undefined') {
  const hostAnswersEveryQueryFalse =
    typeof window.matchMedia === 'function' && !window.matchMedia('(min-width: 1px)').matches;

  if (!hostAnswersEveryQueryFalse) {
    window.matchMedia = (query: string): MediaQueryList => ({
      matches: false,
      media: query,
      onchange: null,
      addListener: () => undefined,
      removeListener: () => undefined,
      addEventListener: () => undefined,
      removeEventListener: () => undefined,
      dispatchEvent: () => false,
    });
  }
}

// react-force-graph-2d (features/topology/TopologyGraph.tsx) paints its nodes on
// a 2d canvas. Without the optional @napi-rs/canvas package jsdom returns null
// from getContext, so the first paint would throw. Every canvas gets one shared
// no-op context, and the members below are the ones a canvas consumer calls.
interface StubCanvasGradient {
  addColorStop(offset: number, color: string): void;
}

interface StubCanvasRenderingContext2D {
  canvas: HTMLCanvasElement;
  fillStyle: unknown;
  strokeStyle: unknown;
  lineWidth: number;
  font: string;
  textAlign: string;
  textBaseline: string;
  globalAlpha: number;
  shadowBlur: number;
  shadowColor: string;
  lineCap: string;
  lineJoin: string;
  save(): void;
  restore(): void;
  translate(x: number, y: number): void;
  scale(x: number, y: number): void;
  rotate(angle: number): void;
  setTransform(a?: number, b?: number, c?: number, d?: number, e?: number, f?: number): void;
  resetTransform(): void;
  beginPath(): void;
  closePath(): void;
  moveTo(x: number, y: number): void;
  lineTo(x: number, y: number): void;
  arc(
    x: number,
    y: number,
    radius: number,
    startAngle: number,
    endAngle: number,
    counterclockwise?: boolean,
  ): void;
  arcTo(x1: number, y1: number, x2: number, y2: number, radius: number): void;
  bezierCurveTo(cp1x: number, cp1y: number, cp2x: number, cp2y: number, x: number, y: number): void;
  quadraticCurveTo(cpx: number, cpy: number, x: number, y: number): void;
  ellipse(
    x: number,
    y: number,
    radiusX: number,
    radiusY: number,
    rotation: number,
    startAngle: number,
    endAngle: number,
    counterclockwise?: boolean,
  ): void;
  rect(x: number, y: number, width: number, height: number): void;
  fillRect(x: number, y: number, width: number, height: number): void;
  clearRect(x: number, y: number, width: number, height: number): void;
  strokeRect(x: number, y: number, width: number, height: number): void;
  fill(): void;
  stroke(): void;
  clip(): void;
  fillText(text: string, x: number, y: number): void;
  strokeText(text: string, x: number, y: number): void;
  drawImage(image: unknown, ...coordinates: number[]): void;
  measureText(text: string): { width: number };
  createLinearGradient(x0: number, y0: number, x1: number, y1: number): StubCanvasGradient;
  createRadialGradient(
    x0: number,
    y0: number,
    r0: number,
    x1: number,
    y1: number,
    r1: number,
  ): StubCanvasGradient;
  createPattern(image: unknown, repetition: string | null): null;
  getImageData(sx: number, sy: number, sw: number, sh: number): { data: Uint8ClampedArray };
  putImageData(imageData: unknown, dx: number, dy: number): void;
  setLineDash(segments: number[]): void;
  getLineDash(): number[];
  isPointInPath(x: number, y: number): boolean;
}

const createStubCanvasContext = (canvas: HTMLCanvasElement): StubCanvasRenderingContext2D => {
  const noop = (): void => undefined;
  return {
    canvas,
    fillStyle: '#000000',
    strokeStyle: '#000000',
    lineWidth: 1,
    font: '10px sans-serif',
    textAlign: 'start',
    textBaseline: 'alphabetic',
    globalAlpha: 1,
    shadowBlur: 0,
    shadowColor: 'rgba(0, 0, 0, 0)',
    lineCap: 'butt',
    lineJoin: 'miter',
    save: noop,
    restore: noop,
    translate: noop,
    scale: noop,
    rotate: noop,
    setTransform: noop,
    resetTransform: noop,
    beginPath: noop,
    closePath: noop,
    moveTo: noop,
    lineTo: noop,
    arc: noop,
    arcTo: noop,
    bezierCurveTo: noop,
    quadraticCurveTo: noop,
    ellipse: noop,
    rect: noop,
    fillRect: noop,
    clearRect: noop,
    strokeRect: noop,
    fill: noop,
    stroke: noop,
    clip: noop,
    fillText: noop,
    strokeText: noop,
    drawImage: noop,
    putImageData: noop,
    setLineDash: noop,
    measureText: () => ({ width: 0 }),
    createLinearGradient: () => ({ addColorStop: noop }),
    createRadialGradient: () => ({ addColorStop: noop }),
    createPattern: () => null,
    getImageData: () => ({ data: new Uint8ClampedArray(4) }),
    getLineDash: () => [],
    isPointInPath: () => false,
  };
};

// Replaced with a fresh map before and after every test, so a canvas that
// outlives one test cannot hand the next one its previous context object.
let canvasContexts = new WeakMap<HTMLCanvasElement, StubCanvasRenderingContext2D>();

const stubContextFor = (canvas: HTMLCanvasElement): StubCanvasRenderingContext2D => {
  const cached = canvasContexts.get(canvas);
  if (cached !== undefined) {
    return cached;
  }
  const created = createStubCanvasContext(canvas);
  canvasContexts.set(canvas, created);
  return created;
};

// A host that really provides 2d contexts (jsdom with @napi-rs/canvas installed)
// keeps them: the first 2d request in a worker decides which side owns 2d, so
// the stub only fills a gap and a test file that never touches a canvas never
// reaches jsdom's not-implemented path. That first request prints jsdom's
// one-time "without installing the @napi-rs/canvas package" notice, which is
// the price of asking the host instead of assuming.
let hostProvides2dContext: boolean | undefined;

if (typeof HTMLCanvasElement !== 'undefined') {
  // A prototype method captured to be forward-called with an explicit receiver.
  // It cannot be arrow-wrapped or `.bind()`ed because the receiver is the canvas
  // instance, which is only known per call; every call below passes it through
  // `.call(this, …)`, which is the binding this rule protects.
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const forwardGetContext = HTMLCanvasElement.prototype.getContext as (
    this: HTMLCanvasElement,
    contextId: string,
    options?: unknown,
  ) => unknown;

  HTMLCanvasElement.prototype.getContext = function getContext(
    this: HTMLCanvasElement,
    contextId: string,
    options?: unknown,
  ): unknown {
    if (contextId !== '2d') {
      // Only 2d is served here; jsdom answers null for every other context type
      // (webgl, bitmaprenderer) anyway.
      return null;
    }
    if (hostProvides2dContext !== false) {
      const nativeContext = forwardGetContext.call(this, '2d', options);
      if (nativeContext !== null) {
        hostProvides2dContext = true;
        return nativeContext;
      }
      hostProvides2dContext = false;
    }
    return stubContextFor(this);
  } as unknown as typeof HTMLCanvasElement.prototype.getContext;
}

// jsdom has no layout, so Element.prototype.scrollIntoView is missing altogether
// and any render that calls it throws a TypeError. Install a no-op so a unit
// that focuses or reveals an element does not crash; components that scroll
// their own region (LogViewer) write scrollTop instead and never reach here.
if (typeof Element !== 'undefined' && typeof Element.prototype.scrollIntoView !== 'function') {
  Element.prototype.scrollIntoView = (): void => undefined;
}

// jsdom 31 defines window.scrollTo only to report it as not implemented: calling
// it logs a jsdom error instead of moving a viewport jsdom does not have. The
// shell resets the document scroll on every route change, so a jsdom host gets a
// no-op — it must neither crash nor log there — while a host with a real
// viewport keeps its own. The user agent is the reliable tell: jsdom's wrapper is
// an ordinary function, so `typeof` cannot separate it from a real one. A test
// that asserts the reset spies on this function after this module has run.
if (typeof window !== 'undefined' && window.navigator.userAgent.includes('jsdom')) {
  window.scrollTo = (): void => undefined;
}

beforeEach(() => {
  // Real timers are the default; a test that wants fake timers opts in from its
  // own beforeEach, which Vitest runs after this file's hooks.
  vi.useRealTimers();
  resizeObserverInstances.length = 0;
  canvasContexts = new WeakMap();
});

afterEach(() => {
  // Unmount every rendered React tree so no test can see another test's DOM,
  // then drop the records the stubbed APIs kept for the test that just ran.
  cleanup();
  resizeObserverInstances.length = 0;
  canvasContexts = new WeakMap();
});
