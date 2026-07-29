import argparse
import asyncio
import logging
from pathlib import Path

from encore_spider import EncoreMirror


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mirror every encore.moe API endpoint")
    parser.add_argument("--out", type=Path, default=Path("data"))
    parser.add_argument(
        "--langs",
        help="Comma-separated languages. Defaults to every language reported by the API.",
    )
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--language-concurrency", type=int, default=1)
    parser.add_argument("--no-progress", action="store_true")
    parser.add_argument(
        "--test",
        action="store_true",
        help="Fetch one detail per resource without replacing existing language data.",
    )
    parser.add_argument("--debug", action="store_true")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    languages = (
        [value.strip() for value in args.langs.split(",") if value.strip()]
        if args.langs
        else None
    )

    async with EncoreMirror(
        args.out,
        args.concurrency,
        language_concurrency=args.language_concurrency,
        progress=not args.no_progress,
    ) as mirror:
        await mirror.run(languages=languages, test=args.test)


if __name__ == "__main__":
    asyncio.run(main())
