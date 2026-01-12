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
#include "tuya_config_defaults.h"
#include "core_mqtt_config.h"
#include "core_mqtt.h"
#include "tuya_transporter.h"
#include "backoff_algorithm.h"
#include "tal_api.h"
#include "tkl_output.h"
#include "netmgr.h"
// #include "tkl_display.h"
#include "tuya_cloud_types.h"

#include "tal_api.h"
#include "tkl_output.h"
#include "tkl_system.h"

#include "lvgl.h"
#include "lv_vendor.h"
#include "board_com_api.h"

 #if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)

typedef enum {
    CAR_FORWARD = 0,
    CAR_BACKWARD,
    CAR_LEFT,
    CAR_RIGHT,
    CAR_STOP
} car_dir_t;

typedef struct {
    int32_t x;
    int32_t y;
    car_dir_t dir;
} car_state_t;

/* GLOBAL state */
static car_state_t g_car_state = {
    .x = 160,
    .y = 120,
    .dir = CAR_STOP
};

static const int32_t MOVE_STEP = 10;

/* Forward declarations */
static void car_ui_update_from_state(void);
static void car_ui_update_from_state_async(void *arg);

#endif

#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
// Car display objects
static lv_obj_t *car_image = NULL;
static lv_obj_t *status_label = NULL;
static lv_obj_t *car_label = NULL;   // <--- ADD THIS LINE
#endif


#if defined(ENABLE_WIFI) && (ENABLE_WIFI == 1)
#include "netconn_wifi.h"
#endif
#if defined(ENABLE_WIRED) && (ENABLE_WIRED == 1)
#include "netconn_wired.h"
#endif

#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
// #include "red_car_img.h"  // Include the car image header
#endif

/***********************************************************
*********************** macro define ***********************
***********************************************************/
#ifdef ENABLE_WIFI
#define DEFAULT_WIFI_SSID "JJ Lake"
#define DEFAULT_WIFI_PSWD "20220315"
#endif
#define NET_READY_MASK (NETMGR_LINK_UP | NETMGR_IPV4_READY) 
/***********************************************************
********************** typedef define **********************
***********************************************************/
typedef struct {
    mqtt_client_config_t config;
    MQTTContext_t mqclient;
    tuya_transporter_t network;
    uint8_t mqttbuffer[CORE_MQTT_BUFFER_SIZE];
} mqtt_client_context_t;


/***********************************************************
********************** variable define *********************
***********************************************************/
// static netmgr_status_e netmgr_status = NETMGR_LINK_DOWN;
 

static mqtt_client_context_t mqtt_client = {0};

// static bool g_ip_ready = false;
static bool g_mqtt_connected = false;
static volatile bool g_net_ready = false;
static volatile bool g_mqtt_started = false;
// static TIMER_ID lvgl_timer_id = NULL;

 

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

    mqtt_client_subscribe(client, "robot/drive", MQTT_QOS_0);
}


static void mqtt_client_disconnected_cb(void *client, void *userdata)
{
    PR_INFO("mqtt client disconnected!");

    // PR_DEBUG("MQTT Client Deinit");
    // mqtt_client_deinit(client);
}

 


static void mqtt_client_message_cb(void *client, uint16_t msgid, const mqtt_client_message_t *msg, void *userdata)
{
    PR_DEBUG("recv message TopicName:%s, payload len:%d", msg->topic, msg->length);
    PR_DEBUG("payload: %.*s", (int)msg->length, (const char *)msg->payload);
 
#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)

if ((msg->length == 7 && strncmp((const char *)msg->payload, "forward", 7) == 0) ||
    (msg->length == 4 && strncmp((const char *)msg->payload, "forw", 4) == 0)) {

    g_car_state.y -= MOVE_STEP;
    g_car_state.dir = CAR_FORWARD;
    PR_NOTICE(">>> CAR MOVING FORWARD <<<");

} else if ((msg->length == 8 && strncmp((const char *)msg->payload, "backward", 8) == 0) ||
           (msg->length == 4 && strncmp((const char *)msg->payload, "back", 4) == 0)) {

    g_car_state.y += MOVE_STEP;
    g_car_state.dir = CAR_BACKWARD;
    PR_NOTICE(">>> CAR MOVING BACKWARD <<<");

} else if (msg->length == 4 && strncmp((const char *)msg->payload, "left", 4) == 0) {

    g_car_state.x -= MOVE_STEP;
    g_car_state.dir = CAR_LEFT;
    PR_NOTICE(">>> CAR MOVING LEFT <<<");

} else if (msg->length == 5 && strncmp((const char *)msg->payload, "right", 5) == 0) {

    g_car_state.x += MOVE_STEP;
    g_car_state.dir = CAR_RIGHT;
    PR_NOTICE(">>> CAR MOVING RIGHT <<<");

} else {

    g_car_state.dir = CAR_STOP;
    PR_NOTICE(">>> CAR STOPPED <<<");
}

lv_async_call(car_ui_update_from_state_async, NULL);
#endif

}

static void car_ui_update_from_state(void)
{
#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)

    if (!car_image || !status_label) return;

    lv_obj_set_pos(car_image, g_car_state.x, g_car_state.y);

   switch (g_car_state.dir) {
case CAR_FORWARD:
    lv_label_set_text(car_label, "Forward");
    break;
case CAR_BACKWARD:
    lv_label_set_text(car_label, "Backward");
    break;
case CAR_LEFT:
    lv_label_set_text(car_label, "Left");
    break;
case CAR_RIGHT:
    lv_label_set_text(car_label, "Right");
    break;
case CAR_STOP:
default:
    lv_label_set_text(car_label, "Stop");
    break;
}


#endif
}

#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
static void car_ui_update_from_state_async(void *arg)
{
    (void)arg;
    car_ui_update_from_state();
}
#endif


static void mqtt_client_subscribed_cb(void *client, uint16_t msgid, void *userdata)
{
    PR_DEBUG("Subscribe successed ID:%d", msgid);
    uint16_t new_msgid = mqtt_client_publish(client, "tuya/tos-test", (const uint8_t *)"hello, tuya-open-sdk-for-device",
                                             strlen("hello, tuya-open-sdk-for-device") + 1, MQTT_QOS_1);
    if (new_msgid <= 0) {
        PR_ERR("Publish failed!");
    }
    PR_DEBUG("Publish msg ID:%d", new_msgid);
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

// #if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
//     // Initialize LVGL display with car
//     lv_obj_t *scr = lv_scr_act();
    
//     // Clear and set background
//     lv_obj_set_style_bg_color(scr, lv_color_hex(0xFFFFFF), LV_PART_MAIN);
    
//     // Create title label
//     lv_obj_t *title = lv_label_create(scr);
//     lv_label_set_text(title, "MQTT Car Control");
//     lv_obj_set_pos(title, 10, 10);
//     lv_obj_set_style_text_font(title, &lv_font_montserrat_16, LV_PART_MAIN);
    
//     // Create car display area (gray background)
//     lv_obj_t *car_area = lv_obj_create(scr);
//     lv_obj_set_size(car_area, 280, 160);
//     lv_obj_set_pos(car_area, 20, 50);
//     lv_obj_set_style_bg_color(car_area, lv_color_hex(0xF0F0F0), LV_PART_MAIN);
//     lv_obj_set_style_border_color(car_area, lv_color_hex(0x000000), LV_PART_MAIN);
//     lv_obj_set_style_border_width(car_area, 2, LV_PART_MAIN);
    
//     // Create car image
//     car_image = lv_img_create(car_area);
//     lv_img_set_src(car_image, &red_car_img);  // Use the real car image
//     lv_obj_set_pos(car_image, car_x - 120, car_y - 60);  // Adjust relative to car_area
//     lv_obj_set_style_bg_color(car_image, lv_color_hex(0xFFFFFF), LV_PART_MAIN);  // Transparent background
    
//     // Create status label
//     status_label = lv_label_create(scr);
//     lv_label_set_text(status_label, "Ready");
//     lv_obj_set_pos(status_label, 20, 230);
//     lv_obj_set_style_text_font(status_label, &lv_font_montserrat_16, LV_PART_MAIN);
    
//     // Create command info label
//     lv_obj_t *info = lv_label_create(scr);
//     lv_label_set_text(info, "Commands: forward/back/left/right");
//     lv_obj_set_pos(info, 20, 260);
//     lv_obj_set_style_text_font(info, &lv_font_montserrat_16, LV_PART_MAIN);
    
//     PR_NOTICE("MQTT Car Control UI initialized");
// #endif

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
    
    mqtt_client_status_t st = mqtt_client_init(&mqtt_client, &mqtt_config);
    if (st != MQTT_STATUS_SUCCESS) {
        PR_ERR("MQTT init failed: %d", st);
        return;
    }

    st = mqtt_client_connect(&mqtt_client);
    if (st != MQTT_STATUS_SUCCESS) {
        PR_ERR("MQTT connect failed: %d", st);
        return;
    }
}

/**
 * @brief  __link_status_cb
 *
 * @param[in] param:Task parameters
 * @return none
 */ 
OPERATE_RET __link_status_cb(void *data)
{
    netmgr_status_e status = (netmgr_status_e)data;

    PR_DEBUG("link status changed: %d", status);

    if (status != NETMGR_LINK_DOWN) {
        if (!g_net_ready) {
            g_net_ready = true;
            g_mqtt_started = false;
            PR_INFO("Network ready");
        }
    } else {
        g_net_ready = false;
        g_mqtt_started = false;
        PR_WARN("Network down");
    }

    return OPRT_OK;
}

// static void lvgl_tick_cb(void *arg)
// {
//     lv_tick_inc(5);
// }



/**
 * @brief user_main
 *
 * @return void
 */
void user_main(void)
{
    // OPERATE_RET rt = OPRT_OK;

    /* basic init */
    tal_log_init(TAL_LOG_LEVEL_DEBUG, 1024, (TAL_LOG_OUTPUT_CB)tkl_log_output);

    PR_NOTICE("Application information:");
    PR_NOTICE("Project name:        %s", PROJECT_NAME);
    PR_NOTICE("App version:         %s", PROJECT_VERSION);
    PR_NOTICE("Compile time:        %s", __DATE__);
    PR_NOTICE("TuyaOpen version:    %s", OPEN_VERSION);
    PR_NOTICE("TuyaOpen commit-id:  %s", OPEN_COMMIT);
    PR_NOTICE("Platform chip:       %s", PLATFORM_CHIP);
    PR_NOTICE("Platform board:      %s", PLATFORM_BOARD);
    PR_NOTICE("Platform commit-id:  %s", PLATFORM_COMMIT);


      /*hardware register*/
    board_register_hardware();

    lv_vendor_init(DISPLAY_NAME);

    /*Change the active screen's background color*/
    lv_obj_set_style_bg_color(lv_screen_active(), lv_color_white(), LV_PART_MAIN);

    /*Create a white label, set its text and align it to the center*/
// Status label (top)
status_label = lv_label_create(lv_screen_active());
lv_label_set_text(status_label, "READY");
lv_obj_align(status_label, LV_ALIGN_TOP_MID, 0, 10);

// Car label (center)
car_label = lv_label_create(lv_screen_active());
lv_label_set_text(car_label, "Stop");  // initial text
lv_obj_align(car_label, LV_ALIGN_CENTER, 0, 0);

// Optional: set screen background color
lv_obj_set_style_bg_color(lv_screen_active(), lv_color_white(), LV_PART_MAIN);
lv_obj_set_style_text_color(lv_screen_active(), lv_color_black(), LV_PART_MAIN);


    lv_vendor_start(5, 1024*8);
  

    tal_kv_init(&(tal_kv_cfg_t){
        .seed = "vmlkasdh93dlvlcy",
        .key = "dflfuap134ddlduq",
    });
    tal_sw_timer_init();
    tal_workq_init();
    tal_time_service_init();
    tuya_tls_init();
    
#if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
    // Initialize LVGL display with proper display driver
    lv_init();
    
    // Get or create display driver (this depends on your board's display setup)
    // The display driver should be initialized by the board's display interface
    lv_disp_t *disp = lv_disp_get_default();
    if (!disp) {
        PR_WARN("No display driver configured - creating dummy display for demo");
        // If no display is available, LVGL will use a dummy driver
    }
    
    PR_NOTICE("LVGL initialized for car control display");
#endif
    
    tal_event_subscribe(EVENT_LINK_STATUS_CHG, "mqtt_client", __link_status_cb, SUBSCRIBE_TYPE_NORMAL);

#if defined(ENABLE_LIBLWIP) && (ENABLE_LIBLWIP == 1)
    TUYA_LwIP_Init();
#endif

    // network init
    netmgr_type_e type = 0;
#if defined(ENABLE_WIFI) && (ENABLE_WIFI == 1)
    type |= NETCONN_WIFI;
#endif
#if defined(ENABLE_WIRED) && (ENABLE_WIRED == 1)
    type |= NETCONN_WIRED;
#endif
    netmgr_init(type);

#if defined(ENABLE_WIFI) && (ENABLE_WIFI == 1)
    netconn_wifi_info_t wifi_info = {0};
    // connect wifi
    strcpy(wifi_info.ssid, DEFAULT_WIFI_SSID);
    strcpy(wifi_info.pswd, DEFAULT_WIFI_PSWD);
    netmgr_conn_set(NETCONN_WIFI, NETCONN_CMD_SSID_PSWD, &wifi_info);
#endif

    // while (1) {
    //     if (netmgr_status == NETMGR_LINK_UP) {
    //         if (!mqtt_started) {
    //             mqtt_client_start();
    //             mqtt_started = true;
    //         }
    //         mqtt_client_yield(&mqtt_client);
    //         tal_system_sleep(100);
    //     } else {
    //         tal_system_sleep(50);
    //     }
    // }
 while (1) {
    if (g_net_ready) {

        if (!g_mqtt_started) {
            mqtt_client_start();
            g_mqtt_started = true;
        }

        mqtt_client_yield(&mqtt_client);
        
// #if defined(ENABLE_LIBLVGL) && (ENABLE_LIBLVGL == 1)
//         // Refresh LVGL display
//         // lv_task_handler();
        
// #include "ui.h"
 

// #endif
        
        tal_system_sleep(100);

    } else {
        tal_system_sleep(200);
    }
}


    return;
}

/**
 * @brief main
 *
 * @param argc
 * @param argv
 * @return void
 */
#if OPERATING_SYSTEM == SYSTEM_LINUX
void main(int argc, char *argv[])
{
    user_main();
    while (1) {
        tal_system_sleep(500);
    }
}
#else

/* Tuya thread handle */
static THREAD_HANDLE ty_app_thread = NULL;

/**
 * @brief  task thread
 *
 * @param[in] arg:Parameters when creating a task
 * @return none
 */
static void tuya_app_thread(void *arg)
{
    user_main();

    tal_thread_delete(ty_app_thread);
    ty_app_thread = NULL;
}

void tuya_app_main(void)
{
    THREAD_CFG_T thrd_param = {0};
    thrd_param.stackDepth = 1024 * 4;
    thrd_param.priority = THREAD_PRIO_1;
    thrd_param.thrdname = "tuya_app_main";
    tal_thread_create_and_start(&ty_app_thread, NULL, NULL, tuya_app_thread, NULL, &thrd_param);
}
#endif
