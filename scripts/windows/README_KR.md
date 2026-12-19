# ShmIPC Windows x64 로컬 IPC 시험

## 준비
1. GitHub Actions의 **ShmIPC Windows x64 Test Package** 실행 화면에서
   ShmIPC-Windows-x64-<commit> 아티팩트를 다운로드하고 별도 폴더에 압축을 풉니다.
2. Windows 파일 탐색기에서 파일 확장명 표시를 켭니다.
3. 공통 실행 파일 `run_test.txt`의 이름을 `run_test.bat`로 바꿉니다.
   개별 시험 바로가기를 쓰려면 원하는 `run_*_test.txt`도 .bat로 바꿉니다.
4. `run_test.bat`를 더블클릭하여 실행 메뉴를 선택합니다.
   EXE는 같은 폴더에 있어야 합니다. Visual Studio나 Python 설치는 필요하지 않습니다.

배포 ZIP에는 .bat/.cmd 파일이 없습니다. 메일 서비스가 EXE 또는 ZIP을
차단할 수도 있으므로 그 경우 GitHub Actions의 원본 다운로드 링크를 사용하세요.
신뢰하는 빌드인지 BUILD_INFO.txt의 커밋 SHA와 EXE SHA256을 확인하세요.

## 실행
| 메뉴 | 명령 프롬프트 명령 | 설명 |
| --- | --- | --- |
| Q | run_test.bat quick | 기존 CI 기본 Gate 7개 |
| S | run_test.bat sustained | 13단계 지속 전송 × 5 구독자 조건, 단계별 10초 |
| B | run_test.bat burst | 13단계 Burst × 5 구독자 조건, 각 10회, 휴지 1초 |
| D | run_test.bat duplex | 독립 발행자가 있는 양방향/다중 토픽 시험 |
| M | run_test.bat mixed | SHM/UDP 혼재 시험 |
| F | run_test.bat full | Gate, Scale, Regression, Full Matrix 전체 (장시간) |

지속 전송 목표 msg/s 및 Burst 메시지 수:
100, 1000, 3000, 5000, 7000, 10000, 15000, 20000, 25000, 30000,
40000, 50000, 60000. 구독자: 1, 20, 40, 80, 100.
메시지 크기 1400바이트, 기존 CI와 같은 인자, 워밍업 및 25000 이하 엄격 판정;
그 이상은 기존 CI의 측정 정책을 유지합니다. 높은 부하에서는 손실이 발생할 수 있습니다.

여러 시험을 동시에 실행하지 마세요. 다른 IPC 인스턴스와 도메인이 충돌할 수 있습니다.
일반 사용자 권한으로 실행합니다. 전원 연결 및 다른 고부하 앱 종료를 권장합니다.
DDS 콜백이 아닌 IPC 성능 시험이며, 실제 성능은 CPU/RAM/OS 등 환경에 따라 달라집니다.

## 결과
시험마다 results 하위에 별도 폴더가 생성됩니다.
- perf.log: 전체 원문 로그 (시험별 실패 후에도 후속 시험 계속)
- perf.jsonl: PERF_JSON 레코드만 추출한 JSON Lines
- summary.txt: 실행 명령 단위 시험 수 및 실패 수
- system.json: CPU, 코어 수, RAM, OS 정보
- BUILD_INFO.txt: 빌드 커밋 및 EXE 체크섬

결과 폴더를 ZIP으로 압축하여 분석용으로 전달하세요.
Windows 메모리 지표는 Linux PSS와 의미가 다를 수 있습니다.
