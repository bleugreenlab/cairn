(() => {
  "use strict";

  // WHY: WebRTC is not governed by `connect-src` everywhere.
  for (const name of [
    "RTCPeerConnection",
    "webkitRTCPeerConnection",
    "RTCDataChannel",
    "RTCSessionDescription",
    "RTCIceCandidate",
  ]) {
    try {
      delete window[name];
    } catch {
      // WHY: the define below shadows a constructor that cannot be deleted.
    }
    try {
      Object.defineProperty(window, name, { value: undefined, configurable: false, writable: false });
    } catch {
      // WHY: already absent and non-configurable.
    }
  }

  // WHY: `frame-src` does not cover `srcdoc` in WKWebView or Chromium.
  // On the observed insertion paths, the nested document loads in a later task, so removal
  // in the mutation microtask happens before it loads.
  const NESTED = "iframe,frame,object,embed";
  const refuseFrames = (root) => {
    new MutationObserver((records) => {
      for (const record of records) {
        for (const node of record.addedNodes) {
          if (node.nodeType !== Node.ELEMENT_NODE) continue;
          if (node.matches(NESTED)) node.remove();
          else for (const nested of node.querySelectorAll(NESTED)) nested.remove();
        }
      }
    }).observe(root, { childList: true, subtree: true });
  };
  refuseFrames(document);
  const attachShadow = Element.prototype.attachShadow;
  Element.prototype.attachShadow = function (init) {
    const root = attachShadow.call(this, init);
    refuseFrames(root);
    return root;
  };
})();
