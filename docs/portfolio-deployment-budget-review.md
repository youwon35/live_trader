# Live 배포의 중앙 자본 제안 검토

`운용 전략`에서 검토할 Live 배포를 선택하고 `기존 배포와 달라진 설정`을 펼친다. `중앙 계획의 자본 배정 제안 검토`에서 현재 배포 기준을 조회하거나 외부 제안 JSON을 붙여넣어 비교할 수 있다.

현재 Live 저장소의 배포 ID, 배포 리비전, 불변 정의 해시와 `ACCOUNT_AVAILABLE_CASH` 기준이 모두 일치해야 비교할 수 있다. Binance 현물의 `observedPercent`는 현재 배정액과 서명 조회의 가용 현금에 맞춘다. 초기 배정 비율은 배포 자료에 남으며, 공용 원장의 현재 배정액·리비전·운용 승인 한도는 별도로 표시한다. 다른 경로의 읽기 전용 비교는 해당 배포에 저장된 초기 배정 비율을 사용한다. 비교에서 배포와 자본 원장을 읽으며, 주문·이체를 요청하는 경로는 호출하지 않는다.

아래 값은 전송 형식의 예시다. 정확한 배포 값은 화면의 `배포 기준 조회`를 사용한다. Binance 현물의 현재 비율은 `같은 계좌의 공용 배정 조회`에서 확인한다. `targetPercent`에 0을 넣으면 비교 결과에 배정 목표 0%를 표시한다.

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

선택한 배포의 Binance 현물 계좌에 공용 자본 배정이 이미 있고, 같은 계좌에 함께 조정할 다른 Live 배정이 있을 때 제안에서 재배정 미리보기를 열 수 있다. 가용 USDT 현금으로 제안의 기존 비율을 환산한 결과가 원장의 배정액과 일치해야 한다. 미리보기에는 현금 기준과 조회 시각, 두 배정의 변경 전·후 금액과 리비전을 담는다. 사용자가 확정하면 공용 원장에서 두 한도가 함께 변경된다. 다음 제안은 변경된 배정액과 당시 가용 현금을 기준으로 작성한다. 가용 현금이 100 USDT라면 30에서 25로 조정한 뒤 같은 배포에 `observedPercent` 25와 `targetPercent` 28을 사용할 수 있다.

받는 쪽은 기존 승인 한도 안에 있어야 한다. 보유분이 있거나 미결 주문, 미확정 예약, 회수할 배정의 거래 이력이 있으면 차단한다. 검토 뒤 계좌·배포 리비전·현금 기준·배정 리비전·공통 주문 중지 상태가 바뀌어도 차단한다. 동일 제안은 같은 검토 ID로 돌아오며 확정한 재배정은 한 번만 기록된다. 다른 앱의 배정을 이동하는 위임이나 체결 이력이 있는 배정의 소유 순현금 회수는 이 범위에서 제공하지 않는다.

확정 응답을 받기 전에 앱 프로세스가 종료된 경우, 같은 계좌와 배포의 유효기간 내 동일 제안 및 검토 ID를 다시 전달하면 기록된 영수증을 조회할 수 있다. 아직 확정되지 않은 제안은 새로 미리보기와 사용자 확인을 거친다.
