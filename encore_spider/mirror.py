import asyncio
import json
import logging
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Iterable

from tqdm import tqdm

from .client import EncoreClient

logger = logging.getLogger(__name__)

LANGUAGE_FOLDERS = {
    "en": "en-us",
    "zh-Hans": "zh-cn",
    "zh-Hant": "zh-tw",
    "ja": "ja-jp",
    "ko": "ko-kr",
    "de": "de-de",
    "es": "es-es",
    "fr": "fr-fr",
    "id": "id-id",
    "pt": "pt-pt",
    "ru": "ru-ru",
    "th": "th-th",
    "vi": "vi-vn",
}


@dataclass(frozen=True)
class DetailSource:
    collections: tuple[str, ...]
    id_key: str


DETAIL_SOURCES = {
    "arearp": DetailSource((), "Id"),
    "character": DetailSource(("roleList",), "Id"),
    "dpmatrix": DetailSource((), "Season"),
    "echo": DetailSource(("Echo", "phantomsList"), "Id"),
    "fotg": DetailSource((), "Id"),
    "info": DetailSource(("infoList",), "Id"),
    "item": DetailSource(("itemList",), "Id"),
    "monster": DetailSource(("monsterList",), "Id"),
    "namecard": DetailSource(("namecardList",), "Id"),
    "phone": DetailSource((), "Id"),
    "rogue": DetailSource(("rogueEvents",), "Id"),
    "term": DetailSource(("termList",), "Id"),
    "title": DetailSource(("titleList",), "Id"),
    "toa": DetailSource(("seasons",), "id"),
    "weapon": DetailSource(("weapons",), "Id"),
    "whiwa": DetailSource((), "Season"),
}


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


async def gather_all(awaitables: Iterable[Awaitable[Any]]) -> list[Any]:
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(awaitable) for awaitable in awaitables]
    return [task.result() for task in tasks]


def extract_ids(resource: str, data: Any) -> list[str]:
    if resource == "story":
        items = (
            story
            for story_type in data.get("storyTypes", [])
            for group in story_type.get("Stories", [])
            for story in group.get("Stories", [])
        )
        return sorted({str(item["Id"]) for item in items if "Id" in item})

    source = DETAIL_SOURCES[resource]
    items = collection_items(source, data)
    return sorted(
        {str(item[source.id_key]) for item in items if source.id_key in item}
    )


def collection_items(source: DetailSource, data: Any) -> list[dict[str, Any]]:
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if not isinstance(data, dict):
        return []
    for key in source.collections:
        value = data.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


def parameterized_resources(openapi: dict[str, Any]) -> set[str]:
    resources: set[str] = set()
    for path, operations in openapi["paths"].items():
        if "get" not in operations or path.count("{") <= 1:
            continue
        segments = path.strip("/").split("/")
        supported = (
            len(segments) == 3
            and segments[0] == "{lang}"
            and segments[2].startswith("{")
        )
        if not supported:
            raise RuntimeError(f"Unsupported documented endpoint shape: {path}")
        resources.add(segments[1])
    return resources


def static_paths(openapi: dict[str, Any]) -> set[str]:
    paths: set[str] = set()
    for path, operations in openapi["paths"].items():
        if "get" not in operations or "{lang}" not in path:
            continue
        if path.count("{") == 1 and path != "/{lang}":
            paths.add(path.removeprefix("/{lang}/"))
    return paths


class EncoreMirror:
    def __init__(
        self,
        output_dir: Path,
        concurrency: int = 20,
        language_concurrency: int = 1,
        progress: bool = True,
    ) -> None:
        self.output_dir = output_dir.resolve()
        self.client = EncoreClient(concurrency)
        self.language_concurrency = language_concurrency
        self.progress = progress

    async def __aenter__(self) -> "EncoreMirror":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.client.close()

    async def run(
        self, languages: list[str] | None = None, test: bool = False
    ) -> None:
        server, openapi = await gather_all(
            [self.client.get(""), self.client.get("openapi.json")]
        )
        available = server["language"]
        selected = languages or available
        unknown = sorted(set(selected) - set(available))
        if unknown:
            raise ValueError(f"Languages not reported by API: {', '.join(unknown)}")
        if test and languages is None:
            selected = selected[:1]
        if test:
            existing = [
                LANGUAGE_FOLDERS.get(language, language)
                for language in selected
                if (
                    self.output_dir / LANGUAGE_FOLDERS.get(language, language)
                ).exists()
            ]
            if existing:
                raise RuntimeError(
                    "Test mode refuses to replace existing language directories: "
                    + ", ".join(existing)
                )

        detail_resources = parameterized_resources(openapi)
        unsupported = detail_resources - (set(DETAIL_SOURCES) | {"story"})
        if unsupported:
            raise RuntimeError(
                "No ID extractor for documented resources: " + ", ".join(unsupported)
            )

        self.output_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="encore-mirror-", dir=self.output_dir.parent
        ) as temporary:
            staging = Path(temporary)
            write_json(staging / "_meta" / "index.json", server)
            write_json(staging / "_meta" / "openapi.json", openapi)

            language_semaphore = asyncio.Semaphore(self.language_concurrency)

            async def mirror(language: str) -> None:
                async with language_semaphore:
                    await self._mirror_language(
                        staging, language, openapi, detail_resources, test
                    )

            await gather_all(mirror(language) for language in selected)

            self._publish(staging, selected)

        logger.info("Mirrored %d languages", len(selected))

    async def _mirror_language(
        self,
        staging: Path,
        language: str,
        openapi: dict[str, Any],
        detail_resources: set[str],
        test: bool,
    ) -> None:
        folder = staging / LANGUAGE_FOLDERS.get(language, language)
        route_data = await self.client.get(language)
        routes = set(route_data["routes"])
        required_paths = static_paths(openapi)
        documented = {path.split("/", 1)[0] for path in required_paths}

        write_json(folder / "_routes.json", route_data)
        indexes = await self._fetch_indexes(language, required_paths)
        optional = await self._fetch_optional_indexes(language, routes - documented)
        indexes.update(optional)
        for path, data in indexes.items():
            write_json(folder / path / "index.json", data)

        manifest: dict[str, Any] = {
            "language": language,
            "routes": sorted(routes),
            "documentedResources": sorted(documented),
            "unavailableRoutes": sorted((routes - documented) - set(optional)),
            "detailCounts": {},
        }
        for resource in sorted(detail_resources):
            index = indexes[resource]
            ids = extract_ids(resource, index)
            id_source = "v2"
            if not ids and self._collection_size(resource, index):
                legacy_index = await self.client.get(
                    f"{language}/{resource}", legacy=True
                )
                ids = extract_ids(resource, legacy_index)
                id_source = "legacy"
            if not ids and self._collection_size(resource, index):
                raise RuntimeError(
                    f"{language}/{resource} contains entries but exposes no detail IDs"
                )

            selected_ids = ids[:1] if test else ids
            unavailable, fallbacks, preserved = await self._fetch_details(
                folder, language, resource, selected_ids
            )
            manifest["detailCounts"][resource] = {
                "listed": len(selected_ids),
                "mirrored": len(selected_ids) - len(unavailable),
                "unavailable": unavailable,
                "legacyFallback": fallbacks,
                "idSource": id_source,
            }
            if preserved:
                manifest["detailCounts"][resource]["preserved"] = preserved
            if unavailable:
                logger.warning(
                    "%s/%s: %d listed details are unavailable upstream",
                    language,
                    resource,
                    len(unavailable),
                )

        write_json(folder / "_manifest.json", manifest)
        logger.info("Prepared %s: %d routes", language, len(routes))

    async def _fetch_indexes(
        self, language: str, paths: Iterable[str]
    ) -> dict[str, Any]:
        ordered = sorted(paths)
        values = await gather_all(
            self.client.get(f"{language}/{path}") for path in ordered
        )
        return dict(zip(ordered, values, strict=True))

    async def _fetch_optional_indexes(
        self, language: str, routes: Iterable[str]
    ) -> dict[str, Any]:
        ordered = sorted(routes)
        values = await gather_all(
            self.client.get_optional(f"{language}/{route}") for route in ordered
        )
        return {
            route: value
            for route, value in zip(ordered, values, strict=True)
            if value is not None
        }

    async def _fetch_details(
        self, folder: Path, language: str, resource: str, ids: list[str]
    ) -> tuple[dict[str, dict[str, int]], list[str], dict[str, dict[str, int]]]:
        async def fetch(
            item_id: str,
        ) -> tuple[str, str, dict[str, int] | None] | None:
            data, status = await self.client.get_detail(
                f"{language}/{resource}/{item_id}"
            )
            if data is None:
                assert status is not None
                data, legacy_status = await self.client.get_detail(
                    f"{language}/{resource}/{item_id}", legacy=True
                )
                if data is None:
                    assert legacy_status is not None
                    statuses = {
                        "primary": status,
                        "secondary": legacy_status,
                    }
                    existing = (
                        self.output_dir
                        / folder.name
                        / resource
                        / f"{item_id}.json"
                    )
                    retryable = any(
                        code == 429 or code >= 500 for code in statuses.values()
                    )
                    if retryable and existing.exists():
                        destination = folder / resource / f"{item_id}.json"
                        destination.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(existing, destination)
                        return item_id, "preserved", statuses
                    if retryable:
                        raise RuntimeError(
                            f"No current or previous data for transiently unavailable "
                            f"detail {language}/{resource}/{item_id}: {statuses}"
                        )
                    return item_id, "unavailable", statuses
                result = item_id, "legacy", None
            else:
                result = None
            write_json(folder / resource / f"{item_id}.json", data)
            return result

        tasks = [asyncio.create_task(fetch(item_id)) for item_id in ids]
        results: list[tuple[str, str, dict[str, int] | None] | None] = []
        try:
            pending = asyncio.as_completed(tasks)
            for task in tqdm(
                pending,
                total=len(tasks),
                desc=f"{language}/{resource}",
                unit="file",
                leave=False,
                disable=not self.progress,
            ):
                results.append(await task)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        unavailable = {
            item_id: statuses
            for item_id, kind, statuses in sorted(
                result for result in results if result is not None
            )
            if kind == "unavailable" and statuses is not None
        }
        fallbacks = [
            item_id
            for item_id, kind, _ in sorted(
                result for result in results if result is not None
            )
            if kind == "legacy"
        ]
        preserved = {
            item_id: statuses
            for item_id, kind, statuses in sorted(
                result for result in results if result is not None
            )
            if kind == "preserved" and statuses is not None
        }
        return unavailable, fallbacks, preserved

    @staticmethod
    def _collection_size(resource: str, data: Any) -> int:
        if resource == "story":
            return sum(
                len(group.get("Stories", []))
                for story_type in data.get("storyTypes", [])
                for group in story_type.get("Stories", [])
            )
        source = DETAIL_SOURCES[resource]
        return len(collection_items(source, data))

    def _publish(self, staging: Path, languages: list[str]) -> None:
        self._replace_directory(staging / "_meta", self.output_dir / "_meta")

        for language in languages:
            name = LANGUAGE_FOLDERS.get(language, language)
            self._replace_directory(staging / name, self.output_dir / name)

    @staticmethod
    def _replace_directory(source: Path, destination: Path) -> None:
        backup = destination.with_name(f".{destination.name}.encore-backup")
        if backup.exists():
            if destination.exists():
                shutil.rmtree(backup)
            else:
                backup.rename(destination)

        had_destination = destination.exists()
        if had_destination:
            destination.rename(backup)
        try:
            source.rename(destination)
        except BaseException:
            if had_destination and backup.exists():
                backup.rename(destination)
            raise
        else:
            if backup.exists():
                shutil.rmtree(backup)
