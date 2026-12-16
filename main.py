import datetime
import itertools
import os
import uuid
import requests
import db
from fastapi import FastAPI, HTTPException, Request, status, File, Form, UploadFile, Depends
from fastapi.responses import Response, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from typing import List
from cacheout import Cache
from typing import Annotated
from auth import admin_token
from file_storage import storage
from fastapi.security import HTTPBasic, HTTPBasicCredentials

app = FastAPI()
bulk_dl_tasks_cache = Cache(maxsize=50)
templates = Jinja2Templates(directory="templates/")
security = HTTPBasic()

origins = [
    "http://127.0.0.1:8000",
    "https://archiveofourown.org"
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"]
)


class WorkReport(BaseModel):
    work_id: int
    updated_time: int
    format: str = "html"
    reporter: str
    title: str = None
    author: str = None


@app.post("/report_work")
async def report_work(work: WorkReport):
    aa_endpoint = os.environ.get("AA_ENDPOINT")
    if aa_endpoint is not None:
        response = requests.get(f"{aa_endpoint}api/check_ao3_work_status",
                                params={"work_id": work.work_id, "authors": work.author, "site": "fanficsaver.com"})
        if not response.ok:
            raise HTTPException(status_code=500, detail="Archive Alliance is not working! Contact the admin to let them know")
        for directive in response.json()["directives"]:
            if directive["directive_type"] in ["removed_notice", "removed_notice_note", "do_not_serve"]:
                raise HTTPException(status_code=403, detail="This work has been removed from fanficsaver at the request of the author.")


    with db.ConnManager():
        job_id = db.queue_work(work.work_id, work.updated_time, work.format, work.reporter, work.title, work.author)
    if job_id is None:
        return {"status": "already fetched"}
    return {"status": "queued", "job_id": job_id}


@app.get("/work_exists/{work_id}")
async def work_exists(work_id: int):
    return {"exists": db.work_exists(work_id)}


@app.get("/job_status")
async def job_status(job_id: int):
    try:
        job_status = db.queue_item_status(job_id)
    except db.JobNotFound:
        raise HTTPException(status_code=404, detail="Job not found")

    if job_status == db.QueueStatus.IN_QUEUE:
        return {"status": "queued", "job_id": job_id}
    if job_status == db.QueueStatus.FAILED:
        return {"status": "failed", "job_id": job_id}
    if job_status == db.QueueStatus.COMPLETED:
        return {"status": "completed", "job_id": job_id}


class JobRequest(BaseModel):
    client_name: str = "Unknown"


@app.post("/request_job", dependencies=[Depends(admin_token)])
async def request_job(job_request: JobRequest):
    with db.ConnManager():
        job = db.get_job(job_request.client_name)

    if job is None:
        return {"status": "queue empty"}

    return {"status": "job assigned", **job.dict()}


class JobFailure(BaseModel):
    dispatch_id: int
    fail_status: int
    report_code: int
    requesting_ip: str


@app.post("/job_fail", dependencies=[Depends(admin_token)])
async def fail_job(job: JobFailure):
    try:
        with db.ConnManager():
            db.mark_dispatch_fail(job.dispatch_id, job.fail_status, job.report_code, job.requesting_ip)
    except db.NotAuthorized:
        raise HTTPException(status_code=403, detail="not authorized to report failure")
    except db.AlreadyReported:
        raise HTTPException(status_code=409, detail="a fail has already been reported")
    except db.JobNotFound:
        raise HTTPException(status_code=404, detail="the dispatch id is invalid")
    # I think it's funny I'm leaving it
    return {"status": "successfully failed!"}


async def extract_supporting_objects(form_data) -> List[db.SupportingObject | db.SupportingCachedObject]:
    supporting_data = []
    for i in itertools.count():
        file: UploadFile = form_data.get(f"supporting_objects_{i}")

        if file is None:
            cached_object_id = form_data.get(f"cached_{i}_object_id")
            cached_url = form_data.get(f"cached_{i}_url")

            if not cached_object_id or not cached_url:
                break

            supporting_data.append(db.SupportingCachedObject(url=cached_url, object_id=cached_object_id))
            continue

        url = form_data.get(f"supporting_objects_{i}_url")
        etag = form_data.get(f"supporting_objects_{i}_etag")
        if url is None or etag is None:
            raise HTTPException(status_code=400, detail="missing url or etag data")
        mimetype = file.headers.get("Content-Type", "")
        file_name = file.filename
        supporting_object = db.SupportingObject(url=url, etag=etag, mimetype=mimetype, file_name=file_name, data=await file.read())
        supporting_data.append(supporting_object)
    return supporting_data


@app.post("/submit_job", dependencies=[Depends(admin_token)])
async def complete_job(dispatch_id: Annotated[int, Form()],
                       report_code: Annotated[int, Form()],
                       requesting_ip: Annotated[str, Form()],
                       work: Annotated[UploadFile, File()],
                       request: Request):
    """For submitting a completed job"""
    form_data = await request.form()
    supporting_objects = await extract_supporting_objects(form_data)

    try:
        with db.ConnManager():
            db.submit_dispatch(dispatch_id, report_code, await work.read(), requesting_ip, supporting_objects)
    except db.NotAuthorized:
        raise HTTPException(status_code=403, detail="not authorized to submit job")
    except db.AlreadyReported:
        raise HTTPException(status_code=409, detail="this job has already been reported on")
    except db.JobNotFound:
        raise HTTPException(status_code=404, detail="the dispatch id is invalid")
    return {"status": "successfully submitted"}


@app.post("/submit_work", dependencies=[Depends(admin_token)])
async def submit_work(work_id: Annotated[int, Form()],
                      work: Annotated[UploadFile, File()],
                      file_format: Annotated[str, Form()],
                      updated_time: Annotated[int, Form()],
                      requester_id: Annotated[str, Form()],
                      author: Annotated[str, Form()],
                      title: Annotated[str, Form()],
                      request: Request):
    """For submitting a work that was never part of an assigned job"""
    form_data = await request.form()
    supporting_objects = await extract_supporting_objects(form_data)

    with db.ConnManager():
        db.sideload_work(work_id, await work.read(), updated_time, requester_id, file_format, supporting_objects,
                         title, author)
    return {"status": "successfully submitted"}

@app.get("/works/{work_id}/{extra:path}")
async def extra_redirect(work_id: int, extra: str):
    return RedirectResponse(f"/works/{work_id}")


def process_removals(works: List[db.Work]) -> List[db.Work]:
    aa_endpoint = os.environ.get("AA_ENDPOINT")
    if aa_endpoint is None:
        return works

    work_id = works[0].work_id
    authors = {work.author for work in works if work.author is not None}

    response = requests.get(f"{aa_endpoint}api/check_ao3_work_status",
                            params={"work_id": work_id, "authors": authors, "site": "fanficsaver.com"})
    if not response.ok:
        raise HTTPException(status_code=500, detail="Archive Alliance is not working! Contact the admin to let them know")

    directives = response.json()["directives"]
    return_works = works.copy()
    for directive in directives:
        if directive["directive_type"] == "do_not_serve":
            raise HTTPException(status_code=404, detail="work not found")
        if directive["directive_type"] == "removed_notice":
            raise HTTPException(status_code=410, detail="This work has been removed at the request of the author")
        if directive["directive_type"] == "removed_notice_note":
            raise HTTPException(status_code=410, detail=f"This work has been removed at the request of the author. "
                                                        f"They have decided to leave the following note: "
                                                        f"{directive['directive_data']}")
        if directive["directive_type"] == "no_history":
            most_recent: db.Work = max(return_works, key=lambda work: work.updated_time)
            if most_recent.patch_of is not None:
                return []
            return_works = [most_recent]
        if directive["directive_type"] == "remove_before_date":
            directive_datetime = datetime.datetime.fromisoformat(directive["directive_data"])
            directive_timestamp = int(directive_datetime.timestamp())
            return_works = [work for work in return_works if work.updated_time > directive_timestamp]
    return return_works


@app.get("/works/{work_id}")
async def get_work(work_id: int, request: Request, version: int = None):
    if version is None:
        work_history = db.get_work_versions(work_id)
        if len(work_history) == 0:
            raise HTTPException(status_code=404, detail="work not found")

        work_history = process_removals(work_history)

        if len(work_history) == 0:
            raise HTTPException(status_code=404, detail="work not found")
        if len(work_history) == 1:
            return RedirectResponse(url=work_history[0].permalink_url)

        return templates.TemplateResponse(
            request,
            name="work_dl.jinja",
            context={"newest_work": work_history[0], "work_history": work_history[1:], "request": request},
        )

    work_meta = db.get_work_version(version)
    if work_meta is None:
        raise HTTPException(status_code=404, detail="version not found")
    if work_meta.work_id != work_id:
        raise HTTPException(status_code=400, detail="invalid request")
    work_allowed_list = process_removals([work_meta])
    if len(work_allowed_list) == 0:
        raise HTTPException(status_code=410,
                            detail="This version of the work is longer available at the request of the author")

    if request.headers.get("If-None-Match") == work_meta.sha1:
        return Response(status_code=304)

    work = storage.get_work(work_meta)
    return Response(content=work,
                    media_type=db.format_mimetypes[work_meta.format],
                    headers={"ETag": work_meta.sha1})


@app.get("/objects/{obj_id}")
async def get_object(obj_id: int):
    supporting_object = db.get_supporting_object_file(obj_id)

    if supporting_object is None:
        raise HTTPException(status_code=404, detail="not found.")

    return Response(content=supporting_object.data,
                    media_type=supporting_object.mimetype,
                    headers={"Cache-Control": "max-age=31536000, immutable"})


class BulkRequest(BaseModel):
    works: List[db.WorkBulkEntry]


@app.post("/works/dl/bulk_prepare")
async def bulk_download_prep(work_requests: BulkRequest):
    dl_key = uuid.uuid4().hex
    bulk_dl_tasks_cache.set(dl_key, work_requests.works)
    return {"dl_id": dl_key}


@app.get("/works/dl/bulk_dl/{dl_id}")
async def bulk_download(dl_id: str):
    works = bulk_dl_tasks_cache.get(dl_id)
    if not works:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Download not valid, please initiate a new download or check that you have the right url.")
    zip_res = db.get_bulk_works(works)
    return StreamingResponse(content=zip_res, media_type="application/zip")


@app.get("/search")
async def search(request: Request, creds: HTTPBasicCredentials = Depends(security), search_type=None, search_term=None):
    if creds.username != "search" or creds.password != os.environ["SEARCH_PASS"]:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="You did not supply the correct password!")

    if search_term is None:
        return templates.TemplateResponse(
            request,
            name="search.jinja"
        )

    if search_type == "author":
        works = db.get_works_by_author(search_term)
    elif search_type == "title":
        works = db.get_works_by_title(search_term)
    else:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Bad search type selected")

    return templates.TemplateResponse(
        request,
        name="search.jinja",
        context={"work_results": works}
    )

# This should stay after all other endpoints
app.mount("/", StaticFiles(directory="static", html=True), name="static")
