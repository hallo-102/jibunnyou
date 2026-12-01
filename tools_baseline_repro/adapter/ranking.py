"""Validation-only five-block rank policies for legacy scoring."""

def apply_five_block_rank(scored, mode):
    if mode == "dense":
        scored = scored.copy()
        scored["five_block_rank"] = (
            scored.groupby("rid_str")["five_block_score"].rank(method="dense", ascending=False).astype(int)
        )
    return scored
