"""Top-level convenience facade for the resumable batch receipt subsystem.

The canonical implementation lives in :mod:`musical_reed_query.reed_batch_receipt`;
this module re-exports its public API so callers can use either import path::

    from musical_reed_query.batch_receipt import BatchReceiptService
    from musical_reed_query.reed_batch_receipt import BatchReceiptService
"""

from __future__ import annotations

from .reed_batch_receipt import (
    DEFAULT_EARLY_DELIVERY_LEAD_MINUTES,
    BatchInquiryService,
    BatchQueryReceipt,
    BatchQueryReceiptService,
    BatchQueryService,
    BatchReceipt,
    BatchReceiptManager,
    BatchReceiptQueryService,
    BatchReceiptReport,
    BatchReceiptService,
    BatchReceiptStore,
    BatchRowInput,
    BatchRowReceipt,
    BatchRowStatus,
    BatchStatus,
    BatchRunReceipt,
    DeliveryDecision,
    DeliveryMode,
    ResumableBatchService,
    RowVerdict,
    build_batch_receipt_payload,
    diff_row_signatures,
    parse_business_timestamp,
    utc_now_iso,
)

__all__ = [
    "BatchReceipt",
    "BatchQueryReceipt",
    "BatchRunReceipt",
    "BatchReceiptReport",
    "BatchRowInput",
    "BatchRowReceipt",
    "BatchRowStatus",
    "BatchStatus",
    "DeliveryDecision",
    "DeliveryMode",
    "RowVerdict",
    "BatchReceiptService",
    "BatchQueryReceiptService",
    "BatchQueryService",
    "BatchReceiptManager",
    "ResumableBatchService",
    "BatchInquiryService",
    "BatchReceiptQueryService",
    "BatchReceiptStore",
    "DEFAULT_EARLY_DELIVERY_LEAD_MINUTES",
    "build_batch_receipt_payload",
    "diff_row_signatures",
    "parse_business_timestamp",
    "utc_now_iso",
]
