import random
import requests
from datetime import datetime
import os
import shutil
from musiql_api.data_models import spotify_item
from settings import Settings, get_settings

import subprocess
import signal

import time

from utility import logger, JobStatus, JobTypes, make_uri, retry, load_codes
from database.db import get_session
from database.models import (
    MusiqlRepository,
    Artists,
    Albums,
    AlbumArtistAssociation,
    RecordArtistAssociation,
    Users,
    UserLirbary,
    UploadJobs,
)
from boto3_tools import S3, get_S3
from tqdm import tqdm
from sqlalchemy.orm import sessionmaker
from sqlalchemy import update
from sqlalchemy.future import select
from sqlalchemy import func
import asyncio
import pickle
from typing import List, Optional


settings: Settings = get_settings()
s3_api: S3 = get_S3()
session_maker: sessionmaker = get_session()


def get_devices(code_holder):
    @retry(code_holder, label="get devices")
    def request_get_devices():
        return requests.get(
            url="https://api.spotify.com/v1/me/player/devices",
            headers={"Authorization": f"Bearer {code_holder['access_token']}"},
            timeout=10,
        )

    response = request_get_devices()
    logger.debug(f"devices: {response.json()}")
    return response


import os, time

DEVICE_NAME = os.environ.get("SPOTIFY_DEVICE_NAME", "musiql-listener")

def get_computer_device_id(code_holder, name=None, timeout=30) -> str:
    name = name or DEVICE_NAME
    deadline = time.time() + timeout
    while True:
        devices = get_devices(code_holder).json().get("devices", [])
        for d in devices:
            if d.get("name") == name:
                return d["id"]
        if time.time() > deadline:
            raise RuntimeError(f"{name!r} not found among: {[d['name'] for d in devices]}")
        time.sleep(2)

device_id = None


def activate_device(code_holder, device_id):
    @retry(code_holder, label=f"request activate device {device_id}")
    def request_activate_device():
        return requests.put(
            "https://api.spotify.com/v1/me/player",
            headers={
                "Authorization": f"Bearer {code_holder['access_token']}",
                "Content-Type": "application/json",
            },
            json={"device_ids": [device_id], "play": False},
            timeout=10,
        )

    r = request_activate_device()
    logger.info(f"activate status={r.status_code} body={r.text}")
    return r


def set_volume(code_holder, device_id, percent: int = 100):
    @retry(code_holder, label=f"set volume on device {device_id} to %{percent}")
    def request_set_volume():
        return requests.put(
            "https://api.spotify.com/v1/me/player/volume",
            params={"volume_percent": percent, "device_id": device_id},
            headers={"Authorization": f"Bearer {code_holder['access_token']}"},
            timeout=10

        )
    r = request_set_volume()
    r.raise_for_status()


def wait_until_active(code_holder, device_id, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        devices = get_devices(code_holder).json().get("devices", [])
        if any(d["id"] == device_id and d.get("is_active") for d in devices):
            return True
        time.sleep(1)
    return False


def trigger_playback(code_holder, uri: str):
    @retry(code_holder, label="trigger playback")
    def request_trigger_playback():
        return requests.put(
            url="https://api.spotify.com/v1/me/player/play",
            params={"device_id": device_id},
            headers={
                "Authorization": f"Bearer {code_holder['access_token']}",
                "Content-Type": "application/json",
            },
            json={
                "uris": [uri],
            },
        )

    response = request_trigger_playback()
    if response.status_code not in (200, 204):
        logger.warning(
            f"trigger_playback failed: {response.status_code} {response.text}"
        )


def record_virtual_audio(output_file: str):
    cmd = ["parecord", "-d", "virtual_sink.monitor", output_file]
    proc = subprocess.Popen(cmd)
    return proc


def wait_until_playing(code_holder, uri, timeout=15, poll_interval=0.5):
    @retry(code_holder, label="wait until playing")
    def poll():
        return requests.get(
            "https://api.spotify.com/v1/me/player",
            headers={"Authorization": f"Bearer {code_holder['access_token']}"},
        )

    deadline = time.time() + timeout
    while time.time() < deadline:
        r = poll()
        if not r.content:
            time.sleep(poll_interval)
            continue
        if r.status_code == 429:
            retry_after = int(r.headers.get("Retry-After", poll_interval))
            time.sleep(retry_after)
            continue
        data = r.json()
        if data and data.get("is_playing") and data["item"]["uri"] == uri:
            yield data.get("progress_ms", 0)
            return

        item = data.get("item") if data else None
        logger.debug(
            f"wait_until_playing: is_playing={data.get('is_playing') if data else None}, item={item.get('uri') if item else None}"
        )
        time.sleep(poll_interval)
        yield None
    return 0


async def scrape_records(code_holder, items: list[tuple[spotify_item, UploadJobs]]):
    for i, (record, job) in tqdm(enumerate(items)):
        try:
            external_record_uri = record.uri

            if job.status == JobStatus.failed and not job.retry:
                continue

            if job.status == JobStatus.failed and job.retry:
                logger.debug(f"attempt to retry job {job.uri}")

            if job.job_type == JobTypes.integration:
                async with session_maker() as session:
                    check_record = select(MusiqlRepository).where(
                        MusiqlRepository.external_uri == external_record_uri,
                    )

                    result = await session.execute(check_record)
                    if result.first() is not None:
                        print(
                            f"record {record.name} by {str([a.name for a in record.artists])} exists -> skip recording"
                        )

                        if job.progress < job.subtasks:
                            job.progress += 1

                        if job.progress == job.subtasks:
                            job.status = "finished"

                        session.add(job)

                        await session.commit()

                        continue

                internal_record_uri = f"record:{make_uri()}"

            elif job.job_type == JobTypes.correction:
                async with session_maker() as session:
                    stmt = (
                        select(MusiqlRepository)
                        .join(
                            UploadJobs,
                            func.split_part(MusiqlRepository.external_uri, ":", 3)
                            == UploadJobs.source_id,
                        )
                        .where(UploadJobs.uri == job.uri)
                    )

                    result = await session.execute(stmt)
                    reported_record: MusiqlRepository = result.scalar_one_or_none()

                    if reported_record is None:
                        raise ValueError(
                            f"no record linked to {JobTypes.correction} uri {job.uri}"
                        )

                internal_record_uri = reported_record.uri

            else:
                raise ValueError(f"unsupported job type {job.job_type}")

            async with session_maker() as session:
                if job.status == JobStatus.failed:
                    stmt = (
                        update(UploadJobs)
                        .where(
                            UploadJobs.uri == job.uri,
                        )
                        .values(status=JobStatus.retrying)
                    )
                else:
                    stmt = (
                        update(UploadJobs)
                        .where(
                            UploadJobs.uri == job.uri,
                        )
                        .values(status=JobStatus.in_progress)
                    )

                await session.execute(stmt)
                await session.commit()

            obj_key = f"musiql_dump/{internal_record_uri}.wav"

            os.makedirs("musiql_dump", exist_ok=True)
            logger.debug(
                f"play {record.name} by {[artist.name for artist in record.artists]}"
            )

            t_rec_start = time.time()
            proc = record_virtual_audio(output_file=obj_key)
            time.sleep(1.0)
            trigger_playback(code_holder, record.uri)
            progress_ms = next(
                (
                    v
                    for v in wait_until_playing(code_holder, record.uri)
                    if v is not None
                ),
                0,
            )
            t_detected = time.time()

            remaining_s = (record.duration_ms - progress_ms) / 1000 + 1.0
            try:
                time.sleep(remaining_s)
            finally:
                proc.send_signal(signal.SIGINT)
                proc.wait()

            trim_start_s = max(0.0, (t_detected - progress_ms / 1000) - t_rec_start)
            tmp_key = obj_key + ".tmp.wav"
            subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-i",
                    f"./{obj_key}",
                    "-ss",
                    str(trim_start_s),
                    "-t",
                    str(record.duration_ms / 1000),
                    f"./{tmp_key}",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            os.replace(tmp_key, obj_key)

            # commit after populating db tables succeeds
            upload_id, parts = s3_api.upload_object_from_path(
                obj_path=obj_key,
                key=obj_key,
            )

            if job.job_type == JobTypes.integration:
                artist_db_objs: list[Artists] = []
                for artist in record.artists:
                    obj = Artists(
                        uri=f"artist:{make_uri()}",
                        artist_name=artist.name,
                        external_uri=artist.uri,
                    )
                    artist_db_objs.append(obj)

                if record.album.release_date_precision == "year":
                    release_date = datetime(
                        year=int(record.album.release_date),
                        month=1,
                        day=1,
                    )
                elif record.album.release_date_precision == "day":
                    release_date = datetime.fromisoformat(record.album.release_date)

                else:
                    raise ValueError(
                        f"unsupported release date precision {record.album.release_date_precision}"
                    )

                album_db_obj = Albums(
                    uri=f"album:{make_uri()}",
                    album_name=record.album.name,
                    release_date=release_date,
                    release_date_precision=record.album.release_date_precision,
                    total_tracks=record.album.total_tracks,
                    cover_preview_url=record.album.images[2].get("url"),
                    cover_thumbnail_url=record.album.images[1].get("url"),
                    cover_full_size_url=record.album.images[0].get("url"),
                    external_uri=record.album.uri,
                )

                async with session_maker() as session:
                    for i, artist in enumerate(artist_db_objs):
                        check_artist = select(Artists).where(
                            Artists.external_uri == artist.external_uri
                        )

                        result = await session.execute(check_artist)
                        artist_obj: Artists = result.scalars().first()
                        if artist_obj is None:
                            session.add(artist)
                        else:
                            artist_db_objs[i] = artist_obj

                    check_album = select(Albums).where(
                        Albums.external_uri == album_db_obj.external_uri
                    )

                    result = await session.execute(check_album)
                    album_obj = result.scalars().first()
                    if album_obj is None:
                        session.add(album_db_obj)
                    else:
                        album_db_obj = album_obj

                    await session.commit()

                    check_record = select(MusiqlRepository).where(
                        MusiqlRepository.external_uri == external_record_uri
                    )

                    result = await session.execute(check_record)
                    if result.first() is None:
                        record_db_obj = MusiqlRepository(
                            uri=internal_record_uri,
                            album_uri=album_db_obj.uri,
                            title=record.name,
                            mime="audio/mpeg",
                            added_by=job.requestor.split("-")[0],
                            duration_ms=record.duration_ms,
                            external_uri=external_record_uri,
                        )
                        session.add(record_db_obj)
                    else:
                        logger.debug(f"record already recorded")
                        continue
                    
                    await session.commit()

                    for artist in artist_db_objs:
                        check_ra_assoc = (
                            select(MusiqlRepository, Artists)
                            .join(
                                RecordArtistAssociation,
                                MusiqlRepository.uri
                                == RecordArtistAssociation.record_uri,
                            )
                            .join(
                                Artists,
                                RecordArtistAssociation.artist_uri == Artists.uri,
                            )
                        ).where(
                            MusiqlRepository.external_uri == record_db_obj.external_uri,
                            Artists.external_uri == artist.external_uri,
                        )

                        result = await session.execute(check_ra_assoc)
                        if result.first() is None:
                            robj = RecordArtistAssociation(
                                record_uri=record_db_obj.uri, artist_uri=artist.uri
                            )
                            session.add(robj)

                        check_aa_assoc = (
                            select(Albums, Artists)
                            .join(
                                AlbumArtistAssociation,
                                Albums.uri == AlbumArtistAssociation.album_uri,
                            )
                            .join(
                                Artists,
                                AlbumArtistAssociation.artist_uri == Artists.uri,
                            )
                        ).where(
                            Albums.external_uri == album_db_obj.external_uri,
                            Artists.external_uri == artist.external_uri,
                        )

                        result = await session.execute(check_aa_assoc)
                        if result.first() is None:
                            aobj = AlbumArtistAssociation(
                                album_uri=album_db_obj.uri, artist_uri=artist.uri
                            )
                            session.add(aobj)

                    check_ur_assoc = (
                        select(Users, MusiqlRepository)
                        .join(UserLirbary, Users.uri == UserLirbary.user_id)
                        .join(
                            MusiqlRepository,
                            UserLirbary.record_id == MusiqlRepository.uri,
                        )
                        .where(
                            MusiqlRepository.external_uri == record_db_obj.external_uri,
                            UserLirbary.user_id == job.requestor,
                        )
                    )

                    result = await session.execute(check_ur_assoc)
                    if result.first() is None:
                        urobj = UserLirbary(
                            user_id=job.requestor, record_id=record_db_obj.uri
                        )

                        session.add(urobj)

                    await session.commit()

            async with session_maker() as session:
                if job.progress < job.subtasks:
                    job.progress += 1

                if job.progress == job.subtasks:
                    job.status = JobStatus.finished
                session.add(job)

                await session.commit()

            metadata_obj_key = f"add_music_jobs/{job.uri}.dump"
            if job.status == JobStatus.finished:
                s3_api.delete_object(metadata_obj_key)

            s3_api.commit_multipart_upload(
                obj_path=obj_key, key=obj_key, upload_id=upload_id, parts=parts
            )
        except Exception as e:
            async with session_maker() as session:
                job.status = JobStatus.failed
                job.err_msg = str(e)
                if e is not ValueError:
                    logger.exception(f"Job failed with a fatal error: {str(e)}")
                    job.retry = True

                session.add(job)
                await session.commit()

            logger.exception(e)


async def collect_jobs() -> Optional[List[UploadJobs]]:
    async with session_maker() as session:
        stmt = (
            select(UploadJobs)
            .where(UploadJobs.status != JobStatus.finished)
            .order_by(UploadJobs.subtasks.asc())
        )
        result = await session.execute(stmt)

        jobs: List[UploadJobs] = result.scalars().all()

        if not jobs:
            logger.info("no unfinished jobs found")
            return None

        return jobs


def clear_dir(path):
    for entry in os.scandir(path):
        if entry.is_dir(follow_symlinks=False):
            shutil.rmtree(entry.path)
        else:
            os.remove(entry.path)


async def _main():

    code_holder = load_codes(s3_api)

    subprocess.run(["pactl", "set-default-sink", "virtual_sink"], check=True)
    logger.debug("Default sink set to virtual_sink")

    global device_id
    device_id = get_computer_device_id(code_holder)
    logger.debug(f"Using device: {device_id}")

    r = activate_device(code_holder, device_id)
    if r.status_code not in (200, 202, 204):
        raise RuntimeError(f"transfer failed: {r.status_code} {r.text}")
    if not wait_until_active(code_holder, device_id):
        logger.warning("device never became active")

    r = set_volume(code_holder, device_id)

    while True:
        jobs = await collect_jobs()
        if jobs is None:
            time.sleep(20)

        async def get_records(jobs):
            all_records_list = []

            if jobs is None:
                return

            n = len(jobs)
            for job in jobs:
                try:
                    metadata_obj_key = f"add_music_jobs/{job.uri}.dump"
                    file_stream = s3_api.pull_obj_stream(metadata_obj_key)
                    data = file_stream.read()

                except KeyError as e:
                    logger.warning(str(e))
                    continue

                record_list: list[spotify_item] = pickle.loads(data)
                records_progress: list[spotify_item] = record_list[job.progress :]

                result = list(
                    zip(
                        records_progress,
                        [job] * len(records_progress),
                        [n] * len(records_progress),
                    )
                )
                all_records_list.extend(result)

            random.shuffle(all_records_list)

            chunks = []
            while all_records_list:
                chunks.append(all_records_list[:10])
                all_records_list = all_records_list[10:]

            sorted_chunks = sorted(chunks, key=lambda chunk: sum(r[2] for r in chunk))

            for chunk in sorted_chunks:
                check_jobs = await collect_jobs()
                if {job.uri for job in check_jobs} != {job.uri for job in jobs}:
                    logger.info(f"remixing jobs with new records + {len(check_jobs)}")
                    get_records(check_jobs)

                yield [r for r, _, _ in chunk], [j for _, j, _ in chunk]

        async for records_chunk in get_records(jobs):
            records, jobs = records_chunk
            items = list(zip(records, jobs))
            await scrape_records(code_holder=code_holder, items=items)

        clear_dir("musiql_dump")


def main():
    asyncio.run(_main())

if __name__ == "__main__":
    main()