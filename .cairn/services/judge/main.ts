// Judge: run a submission against its tests and say whether they passed.
//
// The code runs as a Cairn `run` batch made through ctx.cairn, so it executes
// under the call's delegated authority (this service intersected with the
// caller), in a confined cell, verdict-only. The judge never runs code itself.
// What a run's answer means is judge.ts.
import { serve } from "@cairn/sdk/service";
import { judge } from "./judge.ts";

serve({
  methods: {
    submit: (params, ctx) => judge(params, ctx.cairn),
  },
});
