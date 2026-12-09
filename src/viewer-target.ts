export interface ViewerTargetBinding {
  targetId: string;
  origin: string;
}

export function validViewerTarget(value: any): value is ViewerTargetBinding {
  return (
    !!value &&
    typeof value.targetId === "string" &&
    !!value.targetId &&
    value.targetId.length <= 128 &&
    typeof value.origin === "string" &&
    !!value.origin
  );
}
