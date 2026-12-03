if(NOT WIN32 OR NOT "$ENV{CI}" STREQUAL "true" OR "$ENV{RUNNER_TEMP}" STREQUAL "")
  message(FATAL_ERROR "Run the Modbus MSI lifecycle test on an isolated Windows CI worker.")
endif()

if(NOT EXISTS "${MSI}")
  message(FATAL_ERROR "Modbus MSI not found: ${MSI}")
endif()
# Windows Installer receives the path unchanged, including its separators.
cmake_path(NATIVE_PATH MSI NORMALIZE msi_path)
cmake_path(NATIVE_PATH LOG_DIR NORMALIZE log_dir)

set(service "IotEngine.Modbus")
execute_process(COMMAND sc.exe query "${service}" RESULT_VARIABLE before OUTPUT_QUIET ERROR_QUIET)
if(NOT before EQUAL 1060)
  message(FATAL_ERROR "Modbus installer check requires no existing ${service} service (SCM status=${before}).")
endif()

execute_process(
  COMMAND msiexec.exe /i "${msi_path}" /qn /norestart /l*v "${log_dir}\\modbus-install.log"
  RESULT_VARIABLE installed TIMEOUT 120)
if(NOT installed EQUAL 0)
  message(FATAL_ERROR "Modbus MSI installation failed (${installed}); see ${LOG_DIR}/modbus-install.log")
endif()

execute_process(COMMAND "${PROBE}" RESULT_VARIABLE ipc TIMEOUT 15)
execute_process(
  COMMAND "$ENV{ProgramFiles}/IotEngine Modbus Server/Gui/IotEngine.Modbus.exe" --layout-test
  RESULT_VARIABLE gui TIMEOUT 20)

set(restart "not run")
if(ipc EQUAL 0)
  foreach(stage IN ITEMS session config mixed)
    execute_process(
      COMMAND powershell.exe -NoProfile -NonInteractive -Command "Restart-Service -Name '${service}' -ErrorAction Stop"
      RESULT_VARIABLE restart TIMEOUT 20)
    if(NOT restart EQUAL 0)
      set(restart "${stage} service restart: ${restart}")
      break()
    endif()
    execute_process(COMMAND "${PROBE}" "--after-${stage}-restart" RESULT_VARIABLE restart TIMEOUT 15)
    if(NOT restart EQUAL 0)
      set(restart "${stage} persistence check: ${restart}")
      break()
    endif()
  endforeach()
endif()

execute_process(
  COMMAND msiexec.exe /x "${msi_path}" /qn /norestart /l*v "${log_dir}\\modbus-uninstall.log"
  RESULT_VARIABLE removed TIMEOUT 120)
execute_process(COMMAND sc.exe query "${service}" RESULT_VARIABLE after OUTPUT_QUIET)
if(NOT ipc EQUAL 0 OR NOT gui EQUAL 0 OR NOT restart EQUAL 0 OR NOT removed EQUAL 0 OR NOT after EQUAL 1060)
  message(FATAL_ERROR "Modbus installer check failed (IPC=${ipc}, GUI=${gui}, restart=${restart}, uninstall=${removed}, SCM status=${after}).")
endif()
message(STATUS "PASS Modbus MSI installation, IPC, WinUI layout, service restart and removal")
