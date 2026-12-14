# email-ingestion — Claude 작업 규칙

메일 수집(POP3 `ingest_pop3.py`, 옛 메일 폴더 `ingest_folder.py`) → 규칙(`ae_llm_agent_mail_rule`)으로 부서·레포트 종류 분류 →
로컬 sharedworkspace 저장 → S3 업로드(STORE, `store_to_s3.py`). 다음 단계는 doc-parser(PARSE), rag-preparer(PREPROCESS·UPLOAD),
Curator·MCP 서버는 report-search 저장소.

## 대화
- 답변은 **한국어**로, 쉽고 사람 말투로 씁니다. 결론을 먼저, 근거와 다음 할 일을 뒤에.
- 사용자는 로그를 붙일 때 **메일 제목·키워드를 가립니다**. 가려진 값을 추측하지 말고 가린 것을 전제로 해석합니다.
- 사용자가 서버에서 직접 실행할 명령은 **한 줄로**(특히 `nohup … &`) 줍니다.

## 비밀 정보
- POP3·DB·S3 자격증명, API 키를 코드·git·채팅·로그·커밋 메시지에 넣지 않습니다(`.env`, git 제외). 사용자에게 붙여 달라고 하지 않습니다.
- S3 CA 인증서는 배포 폴더 밖(`/config/work/sharedworkspace/certs/`)에 둡니다 — 재배포 때 지워지지 않게.

## 데이터·운영
- **운영 DB 변경은 명시 스크립트로만**, 기본은 미리보기(dry-run), 적용은 `--apply`(예: `store_reset.py`).
- 메일 행·파이프라인 작업(`ae_llm_agent_pipeline_task`)은 다시 실행해도 안전해야 합니다(이미 끝난 것은 건너뜀, 중간에 끊기면 다음 실행에서 이어감).
- 저장소 4개(email-ingestion, doc-parser, rag-preparer, request-pipeline)는 같은 DB를 씁니다. 한 저장소의 상태값·칼럼을 바꿀 때는 다른 저장소가 그 값을 읽는지 확인합니다.
- 부서 확장(옛 메일 초기 적재 포함) 계획은 report-search의 `docs/mcp_s3_plan.md` F0~F3, S3 키 규칙은 `docs/s3_storage_layout.md`.

## 코드·커밋
- 커밋 메시지·PR·코드 주석에 모델 이름을 쓰지 않습니다.
- 테스트: `python -m pytest -q tests`. 변경 전 실패 목록과 비교해 **새로 생긴 실패가 없는지**로 판단합니다.
- 커밋·푸시는 사용자가 원할 때. 작업 브랜치에서 하고, PR은 요청이 있을 때만 만듭니다.

## 계획 문서
- 파이프라인 작업 계획은 `PIPELINE_WORKPLAN.md`(체크박스). 끝낸 항목은 `[x]`와 커밋 번호, 결정·측정 결과는 날짜와 함께.
- md 문서는 공식 문서가 아니라 작업 기록입니다.
