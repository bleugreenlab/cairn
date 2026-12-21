import { serve } from "@cairn/sdk/service";

serve({
  methods: {
    echo: (params, ctx) => ({ params, caller: ctx.caller }),
    ping: (_params, ctx) => ({ pong: true, source: ctx.service?.source ?? null }),
  },
});
