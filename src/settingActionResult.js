export function settingActionResult(result) {
  if (result?.cancelled) return null;
  if (result?.ok === true) return { status: "saved", label: "저장 완료", tone: "success", detail: result.syncWarning || "" };
  const detail = result?.reason || "서버가 저장 여부를 알려주지 않았습니다.";
  if (result?.outcomeUnknown || typeof result?.ok !== "boolean") {
    return { status: "unknown", label: "저장 결과 미확인", tone: "warning",
      detail: `${detail} 다시 저장하기 전에 연결을 확인하고 현재 설정값을 읽어 주세요.` };
  }
  return { status: "rejected", label: "저장 거절", tone: "danger", detail };
}
