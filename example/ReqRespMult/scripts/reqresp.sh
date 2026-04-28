#!/usr/bin/env bash
# Written in [Amber](https://amber-lang.com/)
# version: 0.5.1-alpha
# We cannot import `bash_version` from `env.ab` because it imports `text.ab` making a circular dependency.
# This is a workaround to avoid that issue and the import system should be improved in the future.
file_exists__37_v0() {
    local path=$1
    [ -f "${path}" ]
    __status=$?
    ret_file_exists37_v0="$(( ${__status} == 0 ))"
    return 0
}

declare -r args_3=("$0" "$@")
echo "Executing Request Response Example"'!'""
command_1="$(echo $PWD)"
__status=$?
if [ "${__status}" != 0 ]; then
    echo "Failed to get current working dir."
fi
current_dir_4="${command_1}"
build_dir_5="${current_dir_4}""/build/"
file_exists__37_v0 "${build_dir_5}""MultiSender"
ret_file_exists37_v0__12_12="${ret_file_exists37_v0}"
if [ "$(( ! ${ret_file_exists37_v0__12_12} ))" != 0 ]; then
    echo "multi_sender missing, looking in ""${build_dir_5}"" for multi_sender"
    exit 1
fi
file_exists__37_v0 "${build_dir_5}""MultiResponder"
ret_file_exists37_v0__17_12="${ret_file_exists37_v0}"
if [ "$(( ! ${ret_file_exists37_v0__17_12} ))" != 0 ]; then
    echo "multi_responder missing, looking in ""${build_dir_5}"" for multi_responder"
    exit 1
fi
"${build_dir_5}""MultiSender" > "${build_dir_5}""MultiSender".txt &
__status=$?
command_2="$(echo $!)"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
multi_sender_pid_6="${command_2}"
"${build_dir_5}""MultiResponder" > "${build_dir_5}""MultiResponder".txt &
__status=$?
command_3="$(echo $!)"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
multi_responder_pid_7="${command_3}"
# Give them more time to sleep
sleep 15
__status=$?
kill ${multi_sender_pid_6} >/dev/null 2>&1
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
kill ${multi_responder_pid_7} >/dev/null 2>&1
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
echo "Terminated experiment."
exit 0
