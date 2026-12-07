"""Resumable batch inquiry receipt subsystem for multilingual reed queries.

Provides durable, resumable batch receipts with per-row content fingerprint
invalidation, idempotent audit reuse, and business-adjudicated early delivery.
"""

from .contracts import (
    BatchReceipt,
    BatchRowInput,
    BatchRowReceipt,
    BatchRowStatus,
    BatchStatus,
    DeliveryDecision,
    DeliveryMode,
    RowVerdict,
    build_batch_receipt_payload,
    diff_row_signatures,
    parse_business_timestamp,
    utc_now_iso,
)
from .service import (
    DEFAULT_EARLY_DELIVERY_LEAD_MINUTES,
    BatchReceiptService,
)
from .store import BatchReceiptStore

# Descriptive aliases for callers that prefer the task vocabulary
# ("batch query receipt" / "batch query service").
BatchQueryReceipt = BatchReceipt
BatchRunReceipt = BatchReceipt
BatchReceiptReport = BatchReceipt
BatchQueryReceiptService = BatchReceiptService
BatchQueryService = BatchReceiptService
BatchReceiptManager = BatchReceiptService
ResumableBatchService = BatchReceiptService
BatchInquiryService = BatchReceiptService
BatchReceiptQueryService = BatchReceiptService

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
