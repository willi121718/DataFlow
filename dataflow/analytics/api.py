from uuid import UUID

from fastapi import APIRouter, Response

from dataflow.api import ErrorResponse
from dataflow.etl.quality import QualityReport
from dataflow.ingestion.api import Database

from .export import MEDIA_TYPES, ExportFormat, export_bytes
from .service import Product, Summary, completed_run, products, summary

router = APIRouter(
    prefix="/api/v1/analytics",
    tags=["Analytics"],
    responses={code: {"model": ErrorResponse} for code in (404, 409, 422, 503)},
)


@router.get("/{etl_run_id}/summary")
def get_summary(etl_run_id: UUID, session: Database) -> Summary:
    return summary(session, etl_run_id)


@router.get("/{etl_run_id}/products")
def get_products(etl_run_id: UUID, session: Database) -> list[Product]:
    return products(session, etl_run_id)


@router.get("/{etl_run_id}/quality")
def get_quality(etl_run_id: UUID, session: Database) -> QualityReport:
    return QualityReport.model_validate(completed_run(session, etl_run_id).quality)


@router.get(
    "/{etl_run_id}/export",
    response_class=Response,
    responses={
        200: {
            "content": {
                media: {"schema": {"type": "string", "format": "binary"}}
                for media in MEDIA_TYPES.values()
            }
        }
    },
)
def export(etl_run_id: UUID, session: Database, format: ExportFormat = "csv") -> Response:
    return Response(
        content=export_bytes(session, etl_run_id, format),
        media_type=MEDIA_TYPES[format],
        headers={"Content-Disposition": f'attachment; filename="dataflow-{etl_run_id}.{format}"'},
    )
