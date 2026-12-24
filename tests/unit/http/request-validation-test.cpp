#include <iostream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/test_app.h>

#include "service/common/edge/edge.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/command/command.types.h"
#include "service/modules/device/device.types.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/gb28181/gb28181.types.h"
#include "service/modules/system/user/user.types.h"
#include "service/utils/json.h"

namespace {
static_assert(std::is_same_v<ruvia::task<ruvia::http_response>::value_type, ruvia::http_response>);
RUVIA_MODEL(CreatedResponse, RUVIA_REQUIRED_FIELD(created, bool), RUVIA_REQUIRED_FIELD(name, ruvia::model_string));

class ValidationRoutes final {
  public:
    RUVIA_CONTROLLER_GROUP("/validation")
    RUVIA_ROUTES_BEGIN(ValidationRoutes)
    RUVIA_POST("/typed-response", typedResponse);
    RUVIA_POST("/devices", createDevice, ruvia::json_body<service::device::CreateDeviceBody>);
    RUVIA_PUT("/devices", updateDevice, ruvia::json_body<service::device::UpdateDeviceBody>);
    RUVIA_POST("/devices/:id/commands", submitCommand, ruvia::path_model<service::command::CommandDeviceParams>, ruvia::json_body<service::command::SubmitCommandBody>);
    RUVIA_POST("/debug", debug, ruvia::json_body<service::device::DeviceDebugBody>);
    RUVIA_POST("/network", network, ruvia::json_body<service::edge_node::NetworkBody>);
    RUVIA_POST("/gateway", gateway, ruvia::json_body<service::edge_node::ModbusGatewayBody>);
    RUVIA_POST("/user", createUser, ruvia::json_body<service::user::CreateUserBody>);
    RUVIA_GET("/users", query, ruvia::query_model<service::user::UserListQuery>);
    RUVIA_GET("/device/:deviceId", device, ruvia::path_model<service::gb28181::GbDeviceParams>);
    RUVIA_GET("/device/:deviceId/channel/:channelId", channel, ruvia::path_model<service::gb28181::GbChannelParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> typedResponse(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, "test-user");
        service::middleware::RequestContext snapshot(c, "test-user");
        (void)request;
        (void)snapshot;
        CreatedResponse response;
        response.set<"created">(true).set<"name">(std::string(8192, 'x') + "设备\"一");
        co_return c.json(response, { .status_ = ruvia::http_status::created });
    }

    ruvia::task<ruvia::http_response> createDevice(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> updateDevice(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> submitCommand(ruvia::buffered_context& c) {
        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> network(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> gateway(ruvia::buffered_context& c, const service::edge_node::ModbusGatewayBody& body) {
        co_return c.json(body);
    }

    ruvia::task<ruvia::http_response> createUser(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> device(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> channel(ruvia::buffered_context& c) {

        co_return c.text("accepted");
    }

    ruvia::task<ruvia::http_response> debug(ruvia::buffered_context& c, const service::device::DeviceDebugBody& body) {

        co_return c.text(std::string_view(body.get<"enabled">() ? "on" : "off"));
    }

    ruvia::task<ruvia::http_response> query(ruvia::buffered_context& c, const service::user::UserListQuery& body) {
        const auto page = std::to_string(body.get<"page">());
        co_return c.text(std::string_view(page));
    }
};

void expect(ruvia::test_app& app, const ruvia::test_request& request, int status, std::string_view message = {}) {
    const auto response = app.dispatch(request);
    if (response.status().value() != status ||
        (!message.empty() && response.body().find(message) == std::string_view::npos)) {
        throw std::runtime_error("请求校验结果不符: " + std::to_string(response.status().value()) + " " + std::string(response.body()));
    }
}
} // namespace

int main() {
    try {
        ruvia::test_app app;
        app.controllers<ValidationRoutes>();
        const auto typed = app.dispatch(ruvia::test_request::post("/validation/typed-response"));
        if (typed.status().value() != 201 ||
            !typed.header("Content-Type").value_or("").starts_with("application/json") ||
            typed.body() != std::string(R"({"created":true,"name":")") + std::string(8192, 'x') + R"(设备\"一"})") {
            throw std::runtime_error("类型化响应未保持状态码或 JSON 序列化");
        }
        expect(app, ruvia::test_request::post("/validation/devices").json("{}"), 400, "name");
        expect(app, ruvia::test_request::put("/validation/devices").json("{}"), 200);
        expect(app, ruvia::test_request::put("/validation/devices").json(R"({"name":""})"), 400);
        expect(app, ruvia::test_request::put("/validation/devices").json(R"({"protocol_config_id":""})"), 200);
        expect(app, ruvia::test_request::post("/validation/devices").json(R"({"name":"device","device_code":"device","protocol_config_id":""})"), 400);
        expect(app, ruvia::test_request::post("/validation/devices").json(R"({"name":"device","device_code":"device","protocol_config_id":"01994172-9ad0-7000-8000-000000000001"})"), 200);
        expect(app, ruvia::test_request::post("/validation/devices").json(R"({"name":"device","device_code":"device","protocol_config_id":"01994172-9AD0-7000-8000-000000000001"})"), 200);
        expect(app, ruvia::test_request::put("/validation/devices").json(R"({"protocol_config_id":"01994172-9ad0-7000-8000-00000000000g"})"), 400);
        const auto commands = "/validation/devices/01994172-9ad0-7000-8000-000000000001/commands";
        const std::string element = R"({"elementId":"01994172-9ad0-7000-8000-000000000002","value":"1"})";
        expect(app, ruvia::test_request::post("/validation/devices/bad/commands").json("{\"elements\":[" + element + "]}"), 400);
        expect(app, ruvia::test_request::post(commands).json("{}"), 400, "elements");
        expect(app, ruvia::test_request::post(commands).json(R"({"elements":[]})"), 400, "elements");
        expect(app, ruvia::test_request::post(commands).json(R"({"elements":[{"value":1}]})"), 400, "value");
        expect(app, ruvia::test_request::post(commands).json("{\"mqttMessageId\":\"bad\",\"elements\":[" + element + "]}"), 400, "mqttMessageId");
        std::string elements = "{\"elements\":[" + element;
        for (int i = 1; i < 256; ++i) {
            elements += "," + element;
        }
        expect(app, ruvia::test_request::post(commands).json(elements + "]}"), 200);
        expect(app, ruvia::test_request::post(commands).json(elements + "," + element + "]}"), 400, "elements");
        std::string debugBody = R"({"enabled":false})";
        const auto disabled = ruvia::test_request::post("/validation/debug").json(debugBody);
        debugBody = R"({"enabled":true})";
        const auto enabled = ruvia::test_request::post("/validation/debug").json(std::move(debugBody));
        expect(app, disabled, 200, "off");
        expect(app, enabled, 200, "on");
        expect(app, disabled, 200, "off");
        for (const auto body : { "{}", R"({"enabled":null})", R"({"enabled":"false"})", R"({"enabled":true,"enabled":false})", "{" }) {
            expect(app, ruvia::test_request::post("/validation/debug").json(body), 400);
        }
        expect(app, ruvia::test_request::post("/validation/debug").body(R"({"enabled":false})", "text/plain"), 415);
        expect(app, ruvia::test_request::post("/validation/debug").body(R"({"enabled":false})", "Application/JSON; charset=utf-8"), 200);
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[{"operation":"upsert","name":"lan"}]})"), 200);
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[],"uplinkPreference":"wired_first","switchMode":true})"), 200);
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[],"uplinkPreference":"wired_first","switchMode":false})"), 400, "switchMode");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[],"uplinkPreference":"wired_first","switchMode":null})"), 400, "switchMode");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[],"uplinkPreference":"wired_first","switchMode":"true"})"), 400, "switchMode");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"switchMode":true})"), 400, "interfaces");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[{"operation":"upsert","name":"bad-name"}]})"), 400, "interfaces[0].name");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[{"operation":"upsert","name":"lan","prefixLength":31}]})"), 400, "interfaces[0].prefixLength");
        expect(app, ruvia::test_request::post("/validation/network").json(R"({"interfaces":[null]})"), 400);
        expect(app, ruvia::test_request::post("/validation/gateway").json(R"({"enabled":true,"port":502,"interfaceName":"lan"})"), 200, R"("unitId":1)");
        for (const auto unitId : { 1, 247 }) {
            expect(app, ruvia::test_request::post("/validation/gateway").json(std::string(R"({"enabled":true,"port":502,"interfaceName":"lan","unitId":)") + std::to_string(unitId) + "}"), 200, std::string(R"("unitId":)") + std::to_string(unitId));
        }
        for (const auto unitId : { "null", "0", "248", "-1", "1.5", "\"1\"", "true", "4294967297" }) {
            expect(app, ruvia::test_request::post("/validation/gateway").json(std::string(R"({"enabled":true,"port":502,"interfaceName":"lan","unitId":)") + unitId + "}"), 400, "unitId");
        }
        expect(app, ruvia::test_request::post("/validation/gateway").json(R"({"enabled":true,"port":502,"interfaceName":"br-lan"})"), 400, "interfaceName");
        expect(app, ruvia::test_request::post("/validation/user").json(R"({"username":"tester","password":"123456","role_ids":["role"],"email":"invalid"})"), 400, "email");
        expect(app, ruvia::test_request::get("/validation/users"), 200, "1");
        expect(app, ruvia::test_request::get("/validation/users?page=2&pageSize=100"), 200, "2");
        expect(app, ruvia::test_request::get("/validation/users?pageSize=101"), 400);
        expect(app, ruvia::test_request::get("/validation/users?page=invalid"), 400);
        expect(app, ruvia::test_request::get("/validation/device/camera"), 200);
        expect(app, ruvia::test_request::get("/validation/device/camera/channel/channel1"), 200);
        expect(app, ruvia::test_request::get("/validation/device/%20"), 400);
        std::cout << "HTTP 请求绑定、字段约束、操作差异及嵌套校验通过\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
