# GPT 작업 인계 가이드 (GitHub 커밋 · Actions 실행 · 시험 결과 리포트 정리)

이 문서는 GPT(또는 GitHub/로컬 연동 에이전트)에게 **① 퍼블릭 저장소 커밋/푸시**, **② GitHub Actions CI 실행 및 모니터링**, **③ `PERF_JSON` 기반 최종 성능 시험 보고서 작성**을 그대로 맡길 수 있도록 준비된 실행 명세와 프롬프트입니다.

---

## 1. 퍼블릭 커밋 전 필수 보안 체크 (민감 용어 유출 0건 검증)

퍼블릭 저장소(`https://github.com/ryudegel/ShmIPC`)에 푸시하기 전, 반드시 아래 명령으로 민감 용어가 0건인지 확인해야 합니다.

```bash
# 0 matches가 나와야 정상 (1건이라도 출력되면 커밋 중단)
# Treat grep status 1 as no matches; any other error is an audit failure.
if grep -rnI -iE 'confidential|proprietary|BEGIN .*PRIVATE KEY|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[A-Z0-9]{16}' include test .github README.md docs/DESIGN_AND_REVIEW.md; then
  echo "AUDIT: review matches"
else
  rc=$?
  [ "$rc" -eq 1 ] && echo "AUDIT PASS: 0 pattern matches" || exit "$rc"
fi
```

---

## 2. GPT용 프롬프트 ① — 변경사항 검토, 커밋 및 GitHub Actions 트리거

아래 블록을 그대로 복사해 GPT(로컬 터미널/Codex/GitHub 연동 환경)에 전달하세요.

```text
[작업 요청: ShmIPC v3 패치 적용, 보안 점검, 커밋/푸시 및 GitHub Actions 실행]

대상 저장소: https://github.com/ryudegel/ShmIPC (브랜치: main)
적용할 파일 목록 (압축 해제된 ShmIPC/ 폴더 기준):
- include/ShmMpmcRing.hpp
- include/IpcRingBridge.hpp
- include/AsyncDispatchQueue.hpp
- test/shm_ring_test.cpp
- CMakeLists.txt
- .github/workflows/shmipc-ci.yml
- .gitignore
- .gitattributes
- README.md
- docs/DESIGN_AND_REVIEW.md
- docs/GPT_HANDOFF_GUIDE.md

수행 절차:
1. 현재 git status와 diff를 점검하고, 퍼블릭 저장소에 민감 내부 프로젝트 용어가 없는지 전수 검색해 0건임을 확인해줘.
2. 로컬 환경에서 Release 빌드(-Wall -Wextra -Werror) 후 빠른 스모크 시험 2개(--role bench --subs 2, --role mixed, --role idle)가 PASS인지 확인해줘.
3. 작성자 이메일이 퍼블릭에 적합한지 확인하고 아래 커밋 메시지로 커밋한 뒤 origin/main에 푸시해줘:

feat: v3 low-CPU MPMC ring, 2-channel mixed test, hang fixes & GitHub Actions CI

- Add 128-bit sleeping_mask O(1) wakeup skip, Linux trylock fast-path, branchless 64-bit Seqlock, and reader cached_head_
- Add topic-scoped bounded backpressure (80% HWM, 300ms stale-consumer isolation) while keeping fixed 34.6MB SHM
- Add zero-idle-CPU Doorbell coalescing (2ms window, active when peers >= 16) and 2-channel SHM/UDP hybrid routing
- Shrink AsyncDispatchQueue default pool to 4096 slots (~9.2MB), remove False Sharing, and switch idle wait to cv_.wait()
- Fix benchmark/chaos hang bugs (attach barrier, stop_all_flag parallel shutdown, async completion counter, RUN_END race)
- Add --role mixed (HF varied-size SHM + LF UDP + 0-msg/s idle apps), --role idle, pooled P99.9 histogram, and PERF_JSON output
- Add GitHub Actions workflow (.github/workflows/shmipc-ci.yml) for 4 build targets + 20~100 subscriber scale matrix

4. 푸시 후 GitHub Actions 워크플로우("ShmIPC Build, Mixed & Perf CI")가 정상 실행되었는지 확인하고, 실행 URL과 Run ID를 알려줘.
```

---

## 3. GPT용 프롬프트 ② — GitHub Actions 결과 수집 및 최종 시험 보고서 정리

GitHub Actions 실행이 완료되면, 아래 프롬프트와 함께 Actions Run URL 또는 다운로드한 `perf_logs/*.jsonl` / `*.log` 아티팩트를 GPT에 전달하세요.

```text
[작업 요청: ShmIPC GitHub Actions 시험 결과 분석 및 리포트 정리]

입력: GitHub Actions Run URL (또는 첨부된 perf_logs/*.log, *.jsonl 아티팩트)
규칙:
- 모든 로그의 `PERF_JSON {...}` 라인을 파싱하여 사실 데이터와 추정 원인을 엄격히 구분할 것.
- 절대 내부 프로젝트 명칭을 사용하지 말고 "ShmIPC" 명칭만 사용할 것.

다음 형식으로 최종 보고서를 정리해줘:

1. 실행 메타정보
   - 커밋 SHA, GitHub Actions Run URL, 전체 Job(4개 빌드 게이트 + Linux Scale Matrix) 성공/실패 현황

2. 4개 빌드 환경 Gate 비교표 (Direct vs Async, 1,400B, 2,000 msg/s, 2 Subs)
   - 열: 환경 | Direct Avg(us) | Direct P99(us) | Async Avg(us) | Async P99(us) | Loss | Idle CPU(%/proc) | Mixed | Chaos | 판정
   - 이전 커밋(Windows Async 평균 426.8us, P99 992.3us) 대비 개선율 명시

3. Linux 20~100 구독자 정속 및 최대 버스트 성능 매트릭스 (1,400B)
   - 열: 시험 조건(Rate × Subs) | Recv/Expected | Loss | Ov(Skip) | Pub(ms) | AllSub(ms) | Avg(us) | P99(us) | P99.9(us) | Doorbell% | MaxOcc% | TotalCPU% | AvgSubPSS(KB) | 판정
   - 목표 달성 여부 체크:
     * 유실 0%, 손상 0건, 자기 에코 0건
     * 만 건당 처리 시간 100ms 이하 여부
     * 80~100 구독자 Doorbell 절감률 및 링 최대 점유율
     * 이전 최대 버스트(100 Sub 76.55% 유실) 대비 개선 효과

4. 혼재 워크로드(--role mixed) 및 무부하 유휴(--role idle) 검증 요약
   - 고빈도 가변 크기(64..1900B) SHM 수신율 및 오버런
   - 저빈도 UDP 및 초당 0건 유휴 앱의 단발 수신율, 거짓 오버런 여부, 유휴 그룹 CPU%
   - 무부하 유휴 시험(idle) 프로세스당 CPU%

5. 잔여 이슈 및 후속 튜닝 권고사항 (실패하거나 목표에 근접한 항목이 있을 경우만)
```

---

## 4. `PERF_JSON` 출력 스키마 참고

### `bench` 모드
```json
{
  "test": "bench",
  "subs": 100,
  "rate": 25000,
  "async": false,
  "channel": "shm",
  "coalesce_us": 2000,
  "expected": 2500000,
  "received": 2500000,
  "loss": 0,
  "corrupt": 0,
  "self_echo": 0,
  "overrun_events": 0,
  "overrun_skipped": 0,
  "pub_api_avg_us": 25.61,
  "pub_ms": 650.68,
  "all_sub_ms": 911.58,
  "avg_us": 52155.95,
  "p99_us": 257000.00,
  "p999_us": 263000.00,
  "doorbell_pct": 0.124,
  "max_ring_occ_pct": 47.85,
  "total_cpu_pct": 90.15,
  "avg_sub_pss_kb": 42187,
  "pass": true
}
```

### `mixed` 모드
```json
{
  "test": "mixed",
  "hf_subs": 16,
  "lf_subs": 4,
  "idle_subs": 4,
  "hf_recv": 639984,
  "hf_expected": 639984,
  "lf_recv": 80,
  "lf_expected": 80,
  "idle_recv": 4,
  "idle_expected": 4,
  "hf_ov": 0,
  "idle_ov": 0,
  "doorbell_pct": 11.929,
  "idle_cpu_pct": 0.19,
  "total_cpu_pct": 197.57,
  "pass": true
}
```

### `idle` 모드
```json
{
  "test": "idle",
  "subs": 20,
  "wall_s": 3.00,
  "total_cpu_pct": 3.33,
  "per_proc_cpu_pct": 0.16,
  "pass": true
}
```
