import { useRef, useState } from "react";
import { request } from "./api.js";
import "./TossAccountSelection.css";

const maskedAccount = /••••\d{4}$/;

export default function TossAccountSelection({ onSave, onBusyChange, settingsSaving, blocker, saved, display }) {
  const [accounts, setAccounts] = useState([]);
  const [selection, setSelection] = useState("");
  const [pending, setPending] = useState("");
  const [notice, setNotice] = useState("");
  const [checkedAt, setCheckedAt] = useState("");
  const busy = useRef(false);
  const disabled = Boolean(pending || settingsSaving || blocker);
  const chosen = selection ? accounts[Number(selection)] : undefined;

  async function run(action, task) {
    if (disabled || busy.current) return;
    busy.current = true;
    setPending(action);
    setNotice("");
    onBusyChange(true);
    try {
      await task();
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "계좌 정보를 처리하지 못했습니다.");
    } finally {
      busy.current = false;
      setPending("");
      onBusyChange(false);
    }
  }

  function discoverAccounts() {
    return run("accounts", async () => {
      setCheckedAt("");
      const payload = await request("/api/toss/accounts", { method: "POST", body: {}, timeoutMs: 60000 });
      if (payload?.ok !== true || !Array.isArray(payload.accounts)) {
        throw new Error(payload?.reason || "계좌 목록을 확인하지 못했습니다. 다시 시도하세요.");
      }
      setAccounts(payload.accounts);
      setSelection("");
      setCheckedAt(new Date().toISOString());
      if (!payload.accounts.length) setNotice("선택 가능한 일반 증권 계좌가 없습니다.");
      else if (saved && !payload.accounts.some(row => row.selected)) {
        setNotice("저장된 계좌가 목록에 없습니다. 사용할 계좌를 다시 선택하세요.");
      }
    });
  }

  function saveAccount() {
    if (!chosen || chosen.selected) return;
    return run("save", async () => {
      const result = await onSave(chosen.accountSeq);
      if (result?.ok !== true) {
        throw new Error(result?.reason || "선택한 계좌의 저장을 확인하지 못했습니다. 다시 시도하세요.");
      }
      setAccounts([]);
      setSelection("");
      setNotice("계좌를 저장했습니다. 운용 화면에서 자료·계좌 준비 검사를 다시 실행하세요.");
    });
  }

  const confirmedLabel = maskedAccount.test(display || "") ? display : "";
  return (
    <section className="live-toss-account-selection" aria-label="사용할 계좌" aria-busy={Boolean(pending)}>
      <div className="live-toss-account-row">
        <span>{saved ? confirmedLabel || "저장됨" : "미선택"}</span>
        {checkedAt && <time dateTime={checkedAt}>계좌 목록 확인 {new Date(checkedAt).toLocaleString("ko-KR")}</time>}
        {!accounts.length && (
          <button className="secondary-button compact-button" disabled={disabled} onClick={discoverAccounts} type="button">
            {pending === "accounts" ? "계좌 조회 중…" : saved ? "변경" : "계좌 선택"}
          </button>
        )}
      </div>
      {accounts.length > 0 && (
        <div className="live-toss-account-row">
          <select aria-label="토스에서 사용할 계좌" disabled={disabled} value={selection}
            onChange={event => { setSelection(event.target.value); setNotice(""); }}>
            <option value="">사용할 계좌 선택</option>
            {accounts.map((row, index) => (
              <option key={row.accountSeq} value={String(index)}>
                {row.label}{row.selected ? " (현재 저장됨)" : ""}
              </option>
            ))}
          </select>
          <button className="secondary-button compact-button" disabled={disabled || !chosen || chosen.selected}
            onClick={saveAccount} type="button">
            {pending === "save" ? "계좌 저장 중…" : "선택한 계좌 저장"}
          </button>
          <button className="secondary-button compact-button" disabled={disabled} type="button"
            onClick={() => { setAccounts([]); setSelection(""); setNotice(""); }}>
            취소
          </button>
        </div>
      )}
      {(blocker || notice) && <p className="workflow-copy" role="status">{blocker || notice}</p>}
    </section>
  );
}
