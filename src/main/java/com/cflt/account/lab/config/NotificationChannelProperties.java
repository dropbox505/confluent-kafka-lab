package com.cflt.account.lab.config;

import java.util.ArrayList;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

import com.cflt.account.lab.enums.NotificationChannel;

import lombok.Data;

@Data
@ConfigurationProperties(prefix = "app.notification")
public class NotificationChannelProperties {

    private List<NotificationChannel> enabledChannels = new ArrayList<>(List.of(NotificationChannel.EMAIL));
}
