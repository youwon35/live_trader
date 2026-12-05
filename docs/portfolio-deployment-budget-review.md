# Live 배포의 중앙 자본 제안 검토

`운용 전략`에서 검토할 Live 배포를 선택하고 `기존 배포와 달라진 설정`을 펼친다. `중앙 계획의 자본 배정 제안 검토`에서 현재 배포 기준을 조회하거나 외부 제안 JSON을 붙여넣어 비교할 수 있다.

현재 Live 저장소의 배포 ID, 배포 리비전, 불변 정의 해시와 기존 자본 배정 기준이 모두 일치할 때만 비교한다. 제안은 `ACCOUNT_AVAILABLE_CASH`의 초기 배정 비율을 나타낸다. 실제 현재 현금, 주문 여유, 포지션 수량과 무관한 비율이다. 불변 정의는 계좌 범위와 전략 원본, 경로를 확인한다. 기존 Paper 승인 배포에서 배정 정책의 출처는 해당 리비전에 저장된 레지스트리이며, 불변 정의가 승인 당시 정책을 다시 인증한다는 의미는 아니다. 비교는 배포·자본 원장을 변경하거나 주문을 전송하지 않는다.

아래 값은 전송 형식의 예시다. 정확한 배포 값은 화면의 `배포 기준 조회`를 사용한다. `targetPercent`의 0은 배정 목표 비율이며 청산 요청이 아니다.

```json
{
  "schemaVersion": "live-deployment-budget-proposal-v1",
  "decisionId": "synthetic-decision",
  "planId": "synthetic-plan",
  "planVersion": 3,
  "deploymentId": "direct:synthetic",
  "deploymentRevision": 7,
  "definitionHash": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
  "capitalBasis": "ACCOUNT_AVAILABLE_CASH",
  "observedPercent": "20.5",
  "targetPercent": "12.75",
  "expiresAt": "2027-01-01T00:00:00Z"
}
```

이 화면은 Live 네이티브 앱의 기존 세션과 Origin 보호를 따르는 `/api/portfolio-manager/deployment-budget-review`에 `{"deploymentId":"…","proposal":{…}}`를 보낸다. 배포 기준만 조회할 때는 `deploymentId`만 전송한다. 같은 배포 ID가 여러 저장소에 나타나거나 저장 트랜잭션이 완료되지 않은 경우, 또는 리비전이 갱신된 경우 검토를 중단한다. 비교 결과는 입력 제안 해시와 `BOUND_REVIEW_ONLY` 상태를 제공한다. 제안 작성 주체와 주문 권한은 Live의 별도 승인 과정에서 확인해야 한다.

## 기존 Binance 현물 배정의 재배정

선택한 배포의 Binance 현물 계좌에 공용 자본 배정이 이미 있고, 같은 계좌에 함께 조정할 다른 Live 배정이 있을 때 제안에서 재배정 미리보기를 열 수 있다. 현재 서명 조회의 USDT 가용 현금으로 제안의 기존 비율을 환산한 결과가 원장의 배정액과 일치해야 한다. 화면에 표시된 두 배정의 변경 전·후 금액을 확인한 다음 사용자가 확정하면 공용 원장에서 두 한도가 함께 변경된다. 증권사 쪽 자금 이동, 주문 전송, 주문 권한 변경과 배포 정의 변경은 없다.

받는 쪽은 기존 승인 한도 안에 있어야 한다. 보유분이 있거나 미결 주문, 미확정 예약, 회수할 배정의 거래 이력이 있으면 차단한다. 검토 뒤 계좌·배포 리비전·현금 기준·배정 리비전·공통 주문 중지 상태가 바뀌어도 차단한다. 동일 제안은 같은 검토 ID로 돌아오며 확정한 재배정은 한 번만 기록된다. 다른 앱의 배정을 이동하는 위임이나 체결 이력이 있는 배정의 소유 순현금 회수는 이 범위에서 제공하지 않는다.
