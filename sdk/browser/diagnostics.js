/*
MIT License

Copyright (c) 2026 Engine SDK contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/
// Opt-in overlay. The host supplies named measurements, independent of transport.
export function createDiagnostics(read = () => ({})) {
  const panel = document.createElement("output");
  panel.dataset.dgDiagnostics = "1";
  panel.setAttribute("aria-live", "off");
  panel.style.cssText =
    "position:fixed;z-index:2147483647;top:max(6px,env(safe-area-inset-top));right:6px;pointer-events:none;white-space:pre;padding:7px 10px;background:#07151ee8;color:#e4fff5;border-radius:7px;font:12px/1.45 monospace";
  document.body.append(panel);
  let start = performance.now(),
    frames = 0,
    raf;
  function frame(now) {
    frames++;
    if (now - start >= 500) {
      panel.textContent = [
        Math.round((frames * 1000) / (now - start)) + " FPS",
        ...Object.entries(read()).map(([k, v]) => k + " " + v),
      ].join("\n");
      start = now;
      frames = 0;
    }
    raf = requestAnimationFrame(frame);
  }
  raf = requestAnimationFrame(frame);
  return () => {
    cancelAnimationFrame(raf);
    panel.remove();
  };
}
