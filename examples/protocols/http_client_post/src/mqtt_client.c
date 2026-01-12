/**
 * @file examples_mqtt_client.c
 * @brief Demonstrates mqtt client usage in Tuya SDK applications.
 *
 * This file provides an example of how to use the mqtt client interface provided by the Tuya SDK to connect to mqtt
 * broker. It includes initializing the SDK, setting up network connections (both WiFi and wired, depending on the
 * configuration), initializing the mqtt client and connect to the mqtt broker, and subscribe/unsubscribe topics,
 * publish/receive message. The example also demonstrates how to publ network link status changes and perform cleanups.
 *
 * Key operations demonstrated in this file:
 * - Initialization of the Tuya SDK and network manager.
 * - initializing mqtt client and connect to mqtt broker.
 * - Handling connect ack and subscribe topics
 * - handling subscribe ack and publish messages
 * - handling publish ack and disconnect the mqtt broker
 * - Cleanup and resource management.
 *
 *
 * @copyright Copyright (c) 2021-2025 Tuya Inc. All Rights Reserved.
 *
 */

#include "tuya_cloud_types.h"
#include "mqtt_client_interface.h"
#include "mqtt_client.h"
#include "tuya_config_defaults.h"
#include "backoff_algorithm.h"
#include "tuya_transporter.h"
#include "tal_api.h"
#include "tkl_output.h"
#include "netmgr.h"
#if defined(ENABLE_WIFI) && (ENABLE_WIFI == 1)
#include "netconn_wifi.h"
#endif
#if defined(ENABLE_WIRED) && (ENABLE_WIRED == 1)
#include "netconn_wired.h"
#endif
#include "mqtt_service.h"

/***********************************************************
*********************** typedef define **********************
***********************************************************/
/**
 * @brief MQTT client context structure definition
 * This matches the internal mqtt_client_context_t structure
 */
typedef struct mqtt_client_context {
    void *config;              // mqtt_client_config_t
    void *mqclient;            // MQTTContext_t
    void *network;             // tuya_transporter_t
    uint8_t mqttbuffer[512];
} mqtt_client_context_impl_t;
#ifdef ENABLE_WIFI
#define DEFAULT_WIFI_SSID "JJ Lake"
#define DEFAULT_WIFI_PSWD "20220315"
#endif
#define NET_READY_MASK (NETMGR_LINK_UP | NETMGR_IPV4_READY) 
/***********************************************************
********************** typedef define **********************
***********************************************************/
/***********************************************************
********************** variable define *********************
***********************************************************/
// static netmgr_status_e netmgr_status = NETMGR_LINK_DOWN;
 

static mqtt_client_context_impl_t mqtt_client = {0};

// static bool g_ip_ready = false;
static bool g_mqtt_connected = false;
static volatile bool g_net_ready = false;
static volatile bool g_mqtt_started = false;
static mqtt_msg_cb_t g_msg_cb = NULL;
static THREAD_HANDLE g_mqtt_thread = NULL;

static const uint8_t emqx_ca_cert[] = 
"-----BEGIN CERTIFICATE-----\n"
"MIIDjjCCAnagAwIBAgIQAzrx5qcRqaC7KGSxHQn65TANBgkqhkiG9w0BAQsFADBh\n"
"MQswCQYDVQQGEwJVUzEVMBMGA1UEChMMRGlnaUNlcnQgSW5jMRkwFwYDVQQLExB3\n"
"d3cuZGlnaWNlcnQuY29tMSAwHgYDVQQDExdEaWdpQ2VydCBHbG9iYWwgUm9vdCBH\n"
"MjAeFw0xMzA4MDExMjAwMDBaFw0zODAxMTUxMjAwMDBaMGExCzAJBgNVBAYTAlVT\n"
"MRUwEwYDVQQKEwxEaWdpQ2VydCBJbmMxGTAXBgNVBAsTEHd3dy5kaWdpY2VydC5j\n"
"b20xIDAeBgNVBAMTF0RpZ2lDZXJ0IEdsb2JhbCBSb290IEcyMIIBIjANBgkqhkiG\n"
"9w0BAQEFAAOCAQ8AMIIBCgKCAQEAuzfNNNx7a8myaJCtSnX/RrohCgiN9RlUyfuI\n"
"2/Ou8jqJkTx65qsGGmvPrC3oXgkkRLpimn7Wo6h+4FR1IAWsULecYxpsMNzaHxmx\n"
"1x7e/dfgy5SDN67sH0NO3Xss0r0upS/kqbitOtSZpLYl6ZtrAGCSYP9PIUkY92eQ\n"
"q2EGnI/yuum06ZIya7XzV+hdG82MHauVBJVJ8zUtluNJbd134/tJS7SsVQepj5Wz\n"
"tCO7TG1F8PapspUwtP1MVYwnSlcUfIKdzXOS0xZKBgyMUNGPHgm+F6HmIcr9g+UQ\n"
"vIOlCsRnKPZzFBQ9RnbDhxSJITRNrw9FDKZJobq7nMWxM4MphQIDAQABo0IwQDAP\n"
"BgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwIBhjAdBgNVHQ4EFgQUTiJUIBiV\n"
"5uNu5g/6+rkS7QYXjzkwDQYJKoZIhvcNAQELBQADggEBAGBnKJRvDkhj6zHd6mcY\n"
"1Yl9PMWLSn/pvtsrF9+wX3N3KjITOYFnQoQj8kVnNeyIv/iPsGEMNKSuIEyExtv4\n"
"NeF22d+mQrvHRAiGfzZ0JFrabA0UWTW98kndth/Jsw1HKj2ZL7tcu7XUIOGZX1NG\n"
"Fdtom/DzMNU+MeKNhJ7jitralj41E6Vf8PlwUHBHQRFXGU7Aj64GxJUTFy8bJZ91\n"
"8rGOmaFvE7FBcf6IKshPECBV1/MUReXgRPTqh5Uykw7+U0b6LJ3/iyK5S9kJRaTe\n"
"pLiaWN0bfVKfjllDiIGknibVb63dDcY3fe0Dkhvld1927jyNxF1WW6LZZm6zNTfl\n"
"MrY=\n"
"-----END CERTIFICATE-----\n";

/***********************************************************
********************** function define *********************
***********************************************************/
// static void mqtt_client_connected_cb(void *client, void *userdata)
// {
//     PR_INFO("mqtt client connected! try to subscribe tuya/tos-test");
//     uint16_t msgid = mqtt_client_subscribe(client, "tuya/tos-test", MQTT_QOS_0);
//     if (msgid <= 0) {
//         PR_ERR("Subscribe failed!");
//     }
//     PR_DEBUG("Subscribe topic robot/drive ID:%d", msgid);
// }
static void mqtt_client_connected_cb(void *client, void *userdata)
{
    g_mqtt_connected = true;
    PR_INFO("MQTT connected");

    uint16_t msgid = mqtt_client_subscribe(client, "robot/drive", MQTT_QOS_0);
    PR_DEBUG("Subscribe to robot/drive, msgid: %d", msgid);
}


static void mqtt_client_disconnected_cb(void *client, void *userdata)
{
    PR_INFO("mqtt client disconnected!");

    // PR_DEBUG("MQTT Client Deinit");
    // mqtt_client_deinit(client);
}

static void mqtt_client_message_cb(void *client, uint16_t msgid, const mqtt_client_message_t *msg, void *userdata)
{
    PR_NOTICE("*** MQTT MESSAGE RECEIVED on topic: %s, payload_len: %d ***", msg->topic, msg->length);
    PR_DEBUG("payload: %.*s", (int)msg->length, (const char *)msg->payload);

    if (g_msg_cb) {
        PR_DEBUG("Invoking registered message callback");
        g_msg_cb(msg->topic, msg->payload, msg->length);
    } else {
        PR_WARN("No message callback registered!");
    }
}

static void mqtt_client_subscribed_cb(void *client, uint16_t msgid, void *userdata)
{
    PR_NOTICE("Successfully subscribed to robot/drive, ID: %d", msgid);
    PR_NOTICE("Waiting for incoming messages on robot/drive...");
    
    /* Optionally send a test message to confirm publishing works */
    const char *publish_msg = "Device online and ready";
    uint16_t new_msgid = mqtt_client_publish(client, "robot/status", (const uint8_t *)publish_msg,
                                             strlen(publish_msg), MQTT_QOS_1);
    if (new_msgid > 0) {
        PR_DEBUG("Published status message, ID: %d", new_msgid);
    } else {
        PR_ERR("Status publish failed!");
    }
}

static void mqtt_client_puback_cb(void *client, uint16_t msgid, void *userdata)
{
    PR_DEBUG("PUBACK successed ID:%d", msgid);
    /* Keep subscription active - don't unsubscribe so messages continue flowing */
    // mqtt_client_unsubscribe(client, "tuya/tos-test", MQTT_QOS_0);
}

static void mqtt_client_start(void)
{
    PR_DEBUG("start mqtt client to c22d3035.ala.us-east-1.emqxsl.com");

    PR_DEBUG("Starting MQTT client...");

    // Manually set system time to ensure certificate validation passes (e.g., > 2013)
    // 1735689600 = Jan 1, 2025
    tal_time_set_posix(1735689600, 100);

    mqtt_client_config_t mqtt_config = { 
        .host = "c22d3035.ala.us-east-1.emqxsl.com",
        .port = 8883,
        .cacert = emqx_ca_cert,
        .cacert_len = strlen((const char*)emqx_ca_cert) + 1,
        .keepalive = 60,
        .timeout_ms = 5000,
        .clientid = "t5ai-core-01",
        .username = "Botler",
        .password = "Botler",
        .on_connected = mqtt_client_connected_cb,
        .on_disconnected = mqtt_client_disconnected_cb,
        .on_message = mqtt_client_message_cb,
        .on_subscribed = mqtt_client_subscribed_cb,
        .on_published = mqtt_client_puback_cb,
        .userdata = NULL
    };
    
    PR_DEBUG("MQTT Config: host=%s, port=%d, clientid=%s, username=%s", 
             mqtt_config.host, mqtt_config.port, mqtt_config.clientid, mqtt_config.username);
    
    mqtt_client_status_t st = mqtt_client_init(&mqtt_client, &mqtt_config);
    if (st != MQTT_STATUS_SUCCESS) {
        PR_ERR("MQTT init failed: %d", st);
        return;
    }
    PR_DEBUG("MQTT init success");

    st = mqtt_client_connect(&mqtt_client);
    if (st != MQTT_STATUS_SUCCESS) {
        PR_ERR("MQTT connect failed: %d", st);
        return;
    }
    PR_DEBUG("MQTT connect initiated");
}

static void mqtt_service_task(void *arg)
{
    int idle_count = 0;
    while (1) {
        if (g_net_ready) {
            if (!g_mqtt_started) {
                mqtt_client_start();
                g_mqtt_started = true;
            }
            mqtt_client_yield(&mqtt_client);
            idle_count = 0;
            tal_system_sleep(100);
        } else {
            idle_count++;
            if (idle_count % 20 == 0) {
                PR_DEBUG("Waiting for network ready, status: %d", g_net_ready);
            }
            tal_system_sleep(200);
        }
    }
}

void mqtt_service_init(void)
{
    THREAD_CFG_T thrd_param = {4096, 4, "mqtt_service", 0};
    tal_thread_create_and_start(&g_mqtt_thread, NULL, NULL, mqtt_service_task, NULL, &thrd_param);
}

void mqtt_service_register_cb(mqtt_msg_cb_t cb)
{
    g_msg_cb = cb;
    if (cb) {
        PR_NOTICE("Message callback registered successfully");
    } else {
        PR_WARN("Null callback registered");
    }
}

void mqtt_service_network_state(bool up)
{
    g_net_ready = up;
    if (!up) {
        g_mqtt_started = false;
    }
}
