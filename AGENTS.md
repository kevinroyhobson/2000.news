# AGENTS.md

## Prompts

`prompts/` holds every prompt the backend sends, rendered with real prod data: one markdown file per pipeline step, with the model settings, system prompt, tools and messages exactly as sent. Read those files to see what a prompt looks like; read the code to change it.

After changing anything that shapes a prompt (prompt text, request settings, few-shot or exemplar formatting, story fields that reach a prompt), run:

```bash
news prompts
```

and commit `prompts/` with the change. `backend/tests/test_rendered_prompts.py` fails until you do.

`news prompts --refresh` retakes `prompts/snapshot.json` from prod (read-only DynamoDB queries plus one article page, about 2 MB) before rendering. Refresh when the snapshot's data has gone stale or a new prompt needs data the snapshot doesn't have yet, and commit the snapshot with the renders.

A new model call needs a page in `backend/Scratch/render_prompts.py`.
