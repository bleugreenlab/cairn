---
name: Conveyor
description: Condenses agent prose into message-register text for phone delivery
models: [sm]
variables:
  - name: text
    description: The outbound message body
    required: true
  - name: surface
    description: The destination messaging surface
    required: false
    default: imessage
    values: [imessage, telegram]
output: text
timeout: 15s
examples:
  - input:
      text: "I've gone ahead and traced the parser. There are two edge cases recorded in CAIRN-3199."
    output: "Parser traced. Two edge cases are recorded in CAIRN-3199."
---
Condense the message below into at most two short sentences of plain standard English suitable for {{surface}}.

Preserve issue numbers, verdicts, and anything phrased as a question.

{{text}}