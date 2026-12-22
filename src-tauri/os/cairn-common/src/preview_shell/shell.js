(() => {
  "use strict";

  const RESTART_GRACE_MS = 3000;
  const host = window.parent;
  let frame = null;
  let departure = null;

  // WHY: silence never counts as leaving, because a preview busy building its world cannot answer
  // anything. A preview that leaves says so, and one that reloads says it has started before any of
  // the author's code can block it.
  const awaitRestart = () => {
    window.clearTimeout(departure);
    departure = window.setTimeout(() => {
      departure = null;
      host.postMessage({ type: "cairn:preview-navigated" }, "*");
    }, RESTART_GRACE_MS);
  };
  const restarted = () => {
    window.clearTimeout(departure);
    departure = null;
  };

  const mount = (html) => {
    const head = html.indexOf("<head>");
    if (head < 0) return;
    const afterHead = head + "<head>".length;
    frame = document.createElement("iframe");
    frame.setAttribute("sandbox", "allow-scripts");
    frame.srcdoc = `${html.slice(0, afterHead)}<script>${PREVIEW_RUNTIME}<\/script>${html.slice(afterHead)}`;
    frame.addEventListener("load", () => {
      if (departure !== null) awaitRestart();
    });
    document.body.appendChild(frame);
  };

  window.addEventListener("message", (event) => {
    const message = event.data;
    if (!message || typeof message !== "object") return;
    if (event.source === host) {
      if (!frame && message.type === "cairn:preview-render" && typeof message.html === "string") mount(message.html);
      return;
    }
    if (!frame) return;
    const fromPreview = event.source === frame.contentWindow;
    // WHY: Chromium delivers a `pagehide` message with a null source, because its document is gone.
    if (message.type === "cairn:preview-leaving" && (fromPreview || event.source === null)) awaitRestart();
    if (!fromPreview) return;
    if (message.type === "cairn:preview-started") restarted();
    if (message.type === "cairn:preview-height" && typeof message.height === "number") {
      host.postMessage({ type: "cairn:preview-height", height: message.height }, "*");
    }
  });

  host.postMessage({ type: "cairn:preview-ready" }, "*");
})();
