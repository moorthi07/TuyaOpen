/**
 * @file mqtt_service.h
 * @brief MQTT Service Interface
 */
#ifndef __MQTT_SERVICE_H__
#define __MQTT_SERVICE_H__

#include "tuya_cloud_types.h"

typedef void (*mqtt_msg_cb_t)(const char* topic, const uint8_t* payload, size_t len);

void mqtt_service_init(void);
void mqtt_service_register_cb(mqtt_msg_cb_t cb);
void mqtt_service_network_state(bool up);

#endif