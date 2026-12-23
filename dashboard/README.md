# GamePulse LiveOps 대시보드
`index.html`을 브라우저에서 직접 열면 됩니다. Docker, Node, 로그인 없이 재생됩니다. 초기 화면은 장애 구간입니다. **처음으로 → 재생**을 눌러 탐지 흐름을 보고, **실시간 / 재정산**을 전환하며 수치 차이를 확인하세요. **기기군**을 iOS로 바꾸면 대조군을 확인할 수 있습니다.

합성 데이터에서 장애 코호트의 전체 완료율은 82%, Android 저사양 신버전은 25% (30/120), 같은 기기의 구버전은 85% (102/120)입니다. 늦게 들어온 완료 이벤트 6건을 반영하면 신버전은 30% (36/120)입니다. 경보는 30%p 이상 격차, 양쪽 100세션 이상, 두 1분 코호트 연속일 때 발동합니다.

## PostgreSQL 원본을 연결하는 방법
기존 Compose 파이프라인의 worker에서 이벤트를 아카이빙한 다음 아래를 PowerShell에서 실행하고, 브라우저의 **JSON 열기**로 파일을 선택합니다.

```powershell
docker compose run --rm --no-deps --entrypoint python worker -m gamepulse.export_dashboard | Set-Content -Encoding UTF8 dashboard\archive.json
```

JSON은 로컬 브라우저에서만 읽고 업로드하지 않습니다. `received_at`은 DB 보관 시각입니다. 보관 시각이 없는 JSON은 이벤트 시각을 도착 시각으로 간주합니다. 첫 단계 이벤트 3개로는 표본이 부족해 경보가 표시되지 않는 것이 정상입니다. 가져오기에서 20MB를 초과하지 않도록 데이터 범위를 제한하세요. 원본 순서나 중복에 상관없이 같은 결과가 나오며, 같은 이벤트 ID의 내용 충돌은 오류로 표시합니다. 파일을 가져올 때 실시간 컷오프는 코호트 종료+2분이며, Flink 워터마크를 구현한 것은 아닙니다.

```text
node --test dashboard/engine.test.js
```

이 버전은 오프라인 리플레이 및 PostgreSQL JSON 내보내기 경로입니다. Flink 작업 실행·체크포인트 검증·Airflow 스케줄링은 다음 단계입니다.
