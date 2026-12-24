(() => {
  "use strict";

  const shell = window.parent;
  const send = (message) => shell.postMessage(message, "*");

  send({ type: "cairn:preview-started" });
  window.addEventListener("pagehide", () => send({ type: "cairn:preview-leaving" }));

  // WHY: a `srcdoc` document resolves `#id` against the shell's URL, which would navigate the
  // frame; any other link would be refused by the policy and leave a blank preview.
  window.addEventListener("click", (event) => {
    const link = event.composedPath().find((node) => node instanceof Element && node.matches("a[href],area[href]"));
    if (!link || event.defaultPrevented) return;
    event.preventDefault();
    const href = link.getAttribute("href").trim();
    if (href.startsWith("#")) window.location.hash = href;
  });

  // WHY: `scrollHeight` is never less than the frame's own height, so content shorter than the
  // frame is measured from its boxes.
  const contentHeight = () => {
    const root = document.documentElement;
    if (root.scrollHeight > window.innerHeight) return root.scrollHeight;
    let bottom = root.getBoundingClientRect().height;
    for (const element of document.body.querySelectorAll("*")) {
      bottom = Math.max(bottom, element.getBoundingClientRect().bottom);
    }
    return Math.ceil(Math.min(bottom, root.scrollHeight));
  };

  let previous = -1;
  const measure = () => {
    const height = contentHeight();
    if (height === previous) {
      send({ type: "cairn:preview-height", height });
      return;
    }
    previous = height;
    measureNextFrame();
  };
  // WHY: animation frames stop in an off-screen frame, and a preview that settled only once
  // scrolled into view would move the transcript under the reader.
  const measureNextFrame = () => {
    let measured = false;
    const once = () => {
      if (measured) return;
      measured = true;
      measure();
    };
    window.requestAnimationFrame(once);
    window.setTimeout(once, 50);
  };
  window.addEventListener("load", measureNextFrame);
})();
