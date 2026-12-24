import asyncio
import os
from pathlib import Path


async def load_tokenizer():
    from transformers import AutoTokenizer

    default_path = Path(__file__).resolve().parent / "tokenizers" / "Qwen3-8B"
    tokenizer_name = os.getenv("MOCK_TOKENIZER", str(default_path))
    return await asyncio.to_thread(AutoTokenizer.from_pretrained, tokenizer_name)


def count_prompt_tokens(tokenizer, messages: list[dict]) -> int:
    token_ids = tokenizer.apply_chat_template(
        messages,
        tokenize=True,
        add_generation_prompt=True,
        return_dict=False,
    )
    return len(token_ids)
