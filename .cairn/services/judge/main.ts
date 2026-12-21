import { serve } from "@cairn/sdk/service";
import { judge } from "./judge.ts";

serve({
  methods: {
    submit: (params, ctx) => judge(params, ctx.cairn),
  },
});
