#!/usr/bin/env bash
# 지금 보낼 차례면 go=true, 아니면 go=false를 출력한다.
# 버튼 실행은 항상 진행한다. 예약 실행은 한국 시간 18시 이후이고 오늘 아직 안 보냈을 때만 진행한다.
hour=${NOW_HOUR:-$(TZ=Asia/Seoul date +%-H)}
today=${NOW_DATE:-$(TZ=Asia/Seoul date +%F)}
last=$(cat last_sent.txt 2>/dev/null | tr -d '\r\n')
if [ "$EVENT" != "schedule" ]; then echo "go=true"
elif [ "$hour" -ge 18 ] && [ "$last" != "$today" ]; then echo "go=true"
else echo "go=false"; fi
echo "한국 ${today} ${hour}시, 마지막 발송 ${last:-없음}" >&2
