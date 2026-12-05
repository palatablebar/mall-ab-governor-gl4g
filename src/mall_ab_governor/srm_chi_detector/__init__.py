"""M4 样本比例失配 SRM 卡方统计检验与 Welford 稳定方差归约公开门面。"""

from mall_ab_governor.srm_chi_detector.contracts import (
    BucketSrmDetail,
    DispersionSummary,
    SrmEvaluationReport,
)
from mall_ab_governor.srm_chi_detector.service import SrmChiDetectorService

__all__ = [
    "BucketSrmDetail",
    "DispersionSummary",
    "SrmEvaluationReport",
    "SrmChiDetectorService",
]
