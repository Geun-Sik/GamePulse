# GamePulse | 게임 LiveOps 데이터 플랫폼

게임 버전·기기군별 튜토리얼 완료율 이상을 감지하고, 늦게 도착한 이벤트를 정산해 공식 지표를 복구하는 데이터 엔지니어링 포트폴리오. 모든 이벤트는 합성 데이터입니다.

## 첫 개발 단계: Kafka → PostgreSQL 원본 보관

같은 시드로 세션 시작, 튜토리얼 시작, 완료 이벤트 3개를 생성합니다. Kafka 메시지 키는 `session_id`입니다. 원본 테이블은 `(topic, kafka_partition, kafka_offset)`을 기본키로 하고, DB 트랜잭션이 끝난 뒤 Kafka 오프셋을 동기 커밋합니다. 같은 오프셋이 재전달돼도 행은 중복되지 않습니다. 같은 이벤트 ID가 다른 오프셋으로 들어오면 원본은 보존하고, 논리 중복 제거는 후속 집계 단계에서 합니다. 이 구현은 end-to-end exactly-once를 주장하지 않습니다.

## 실행 (Windows PowerShell)

PyCharm에서 이 폴더를 여세요. Docker Desktop과 Compose가 실행 중이면 PyCharm 터미널에서도 아래 명령을 사용할 수 있습니다. Python은 컨테이너에 포함됩니다.

```powershell
docker compose up -d --wait kafka postgres
docker compose run --rm worker send
docker compose run --rm worker archive
docker compose exec -T postgres psql -U gamepulse -d gamepulse -c "SELECT kafka_offset, payload->>'event_type' AS event_type FROM raw.game_events ORDER BY kafka_offset;"
```

위 수동 예시는 새 볼륨에서 세 이벤트를 한 번 보내는 흐름입니다. 반복 검증은 매번 고유한 Compose 프로젝트를 만드는 아래 테스트를 사용하세요.

```powershell
docker compose build worker
docker compose run --rm --no-deps --entrypoint python worker -m unittest discover -s tests -v
.\scripts\smoke.ps1
```

장애 테스트: DB 저장 직후 세 번째 메시지(오프셋 2)에서 종료 → 같은 소비자 그룹으로 재시작 → 오프셋 2를 다시 처리했지만 3행 유지 → 같은 이벤트를 새 오프셋으로 보내 원본 4행 / 고유 이벤트 3개 확인. 테스트가 출력하는 정리 명령은 이 테스트만의 별도 볼륨을 지웁니다.

## 2단계: Kafka → Flink → PostgreSQL 실시간 집계

프로젝트 루트의 PowerShell에서:

```powershell
.\scripts\flink-smoke.ps1
```

Windows 개인 PC에서 합성 이벤트 2,236건을 사용해 12개 코호트를 검증했습니다. Android 저사양 기기에서 구버전 102/120(85%)과 신버전 30/120(25%)을 비교해 2분 연속 하락에만 경보를 냈습니다. iOS는 정상, 99세션 그룹은 표본 부족으로 구분했습니다. 마감 후 도착한 완료 이벤트 7건은 중복을 제거해 6건으로 따로 저장했고, 기존 코호트 값은 바뀌지 않았습니다. Flink 체크포인트 파일 생성도 확인했습니다.

- [실행 방법과 처리 기준](stream/README.md)
- [실제 PostgreSQL 조회 결과](stream/evidence/flink-smoke-2026-12-21.csv)
- [실시간 데이터 집계 테이블과 경보 쿼리](db/live.sql)
- [기존 대시보드](dashboard/index.html): 샘플 리플레이 및 아카이브 JSON 입력용입니다. Flink 결과를 자동으로 갱신하는 화면은 아직 연결하지 않았습니다.

다음 단계는 TaskManager 강제 종료 후 복구 검증, Airflow 배치 정산으로 지연 이벤트 반영, 실시간 대시보드 연결입니다.


## Public portfolio
- Live demo: https://gsleelab.com/gamepulse/
- Reviewed source snapshot; deployment credentials and machine-specific infrastructure settings are excluded. Raw bulk source datasets are not included. See the documented official data sources.

Local Compose credentials are demonstration-only. Use unique credentials and private database networks for any real deployment.

The hosted demo is a browser-based replay of synthetic events, not a live Kafka endpoint.
