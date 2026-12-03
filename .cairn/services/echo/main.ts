// The smallest project service: answers `echo` with what it was sent and the
// caller frame the runner attached, and `ping` with the source it runs.
import { serve } from "@cairn/sdk/service";

serve({
  methods: {
    echo: (params, ctx) => ({ params, caller: ctx.caller }),
    ping: (_params, ctx) => ({ pong: true, source: ctx.service?.source ?? null }),
  },
});
