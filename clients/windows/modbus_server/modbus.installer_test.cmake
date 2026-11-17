if(NOT WIN32 OR NOT "$ENV{CI}" STREQUAL "true" OR "$ENV{RUNNER_TEMP}" STREQUAL "")
  message(FATAL_ERROR "Run the Modbus MSI lifecycle test on an isolated Windows CI worker.")
endif()

set(service "IotEngine.Modbus")
execute_process(COMMAND sc.exe query "${service}" RESULT_VARIABLE before OUTPUT_QUIET)
if(before EQUAL 0)
  message(FATAL_ERROR "${service} is already installed.")
endif()

execute_process(
  COMMAND msiexec.exe /i "${MSI}" /qn /norestart /l*v "${LOG_DIR}/modbus-install.log"
  RESULT_VARIABLE installed TIMEOUT 120)
if(NOT installed EQUAL 0)
  message(FATAL_ERROR "Modbus MSI installation failed: ${installed}")
endif()

execute_process(COMMAND "${PROBE}" RESULT_VARIABLE ipc TIMEOUT 15)
execute_process(
  COMMAND "$ENV{ProgramFiles}/IotEngine Modbus Server/Gui/IotEngine.Modbus.exe" --layout-test
  RESULT_VARIABLE gui TIMEOUT 20)

execute_process(
  COMMAND msiexec.exe /x "${MSI}" /qn /norestart /l*v "${LOG_DIR}/modbus-uninstall.log"
  RESULT_VARIABLE removed TIMEOUT 120)
execute_process(COMMAND sc.exe query "${service}" RESULT_VARIABLE after OUTPUT_QUIET)
if(NOT ipc EQUAL 0 OR NOT gui EQUAL 0 OR NOT removed EQUAL 0 OR NOT after EQUAL 1060)
  message(FATAL_ERROR "Modbus installer check failed (IPC=${ipc}, GUI=${gui}, uninstall=${removed}, SCM status=${after}).")
endif()
