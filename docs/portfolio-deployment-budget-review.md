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
