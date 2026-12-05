"""M2 多层正交实验矩阵、防跨层污染核验与重叠生效窗拦截公开门面。"""

from mall_ab_governor.ortho_layer_matrix.contracts import (
    CrossLayerContaminationError,
    LayerAssignmentEntry,
    MultiLayerAssignmentVerdict,
    OrthogonalityAuditReport,
    WindowConflictFinding,
    WindowOverlapConflictError,
)
from mall_ab_governor.ortho_layer_matrix.service import OrthoLayerMatrixService

__all__ = [
    "CrossLayerContaminationError",
    "LayerAssignmentEntry",
    "MultiLayerAssignmentVerdict",
    "OrthogonalityAuditReport",
    "WindowConflictFinding",
    "WindowOverlapConflictError",
    "OrthoLayerMatrixService",
]
