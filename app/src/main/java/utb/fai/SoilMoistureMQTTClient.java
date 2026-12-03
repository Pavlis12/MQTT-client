package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

public class SoilMoistureMQTTClient {

    private MqttClient client;
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private final Object lock = new Object();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final ExecutorService commandExecutor = Executors.newSingleThreadExecutor();
    private ScheduledFuture<?> irrigationStopTask;
    private long irrigationTimerGeneration = 0;

    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID, new MemoryPersistence());

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);

            client.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String payload = new String(message.getPayload(), StandardCharsets.UTF_8).trim();
                    commandExecutor.submit(() -> handleCommand(payload));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            client.connect(options);
            client.subscribe(Config.TOPIC_IN);

            sendHumidity();

            scheduler.scheduleAtFixedRate(this::sendHumidity, 10, 10, TimeUnit.SECONDS);

        } catch (MqttException e) {
            e.printStackTrace();
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                sendIrrigationStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                break;
        }
    }

    private void sendHumidity() {
        synchronized (lock) {
            float value = humiditySensor.readRAWValue();
            if (humiditySensor.hasFault()) {
                publishMessage(Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT);
            } else {
                publishMessage(Config.RESPONSE_HUMIDITY + ";" + value);
            }
        }
    }

    private void sendIrrigationStatus() {
        synchronized (lock) {
            String state = irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off";
            publishMessage(Config.RESPONSE_STATUS + ";" + state);
        }
    }

    private void startIrrigation() {
        synchronized (lock) {
            if (!irrigationSystem.isActive()) {
                irrigationSystem.activate();
                if (irrigationSystem.hasFault()) {
                    publishMessage(Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT);
                    return;
                }
            }

            scheduleAutoStop();
            publishMessage(Config.RESPONSE_STATUS + ";irrigation_on");
        }
    }

    private void stopIrrigation() {
        synchronized (lock) {
            cancelAutoStop();

            if (irrigationSystem.isActive()) {
                irrigationSystem.deactivate();
                if (irrigationSystem.hasFault()) {
                    publishMessage(Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT);
                    return;
                }
            }

            publishMessage(Config.RESPONSE_STATUS + ";irrigation_off");
        }
    }

    private void scheduleAutoStop() {
        cancelAutoStop();
        final long currentGeneration = ++irrigationTimerGeneration;

        irrigationStopTask = scheduler.schedule(() -> {
            synchronized (lock) {
                if (currentGeneration != irrigationTimerGeneration) {
                    return;
                }
                if (irrigationSystem.isActive()) {
                    irrigationSystem.deactivate();
                    if (irrigationSystem.hasFault()) {
                        publishMessage(Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT);
                        return;
                    }
                    publishMessage(Config.RESPONSE_STATUS + ";irrigation_off");
                }
            }
        }, 30, TimeUnit.SECONDS);
    }

    private void cancelAutoStop() {
        irrigationTimerGeneration++;
        if (irrigationStopTask != null && !irrigationStopTask.isDone()) {
            irrigationStopTask.cancel(false);
        }
    }

    private void publishMessage(String payload) {
        try {
            if (client != null && client.isConnected()) {
                MqttMessage message = new MqttMessage(payload.getBytes(StandardCharsets.UTF_8));
                client.publish(Config.TOPIC_OUT, message);
            }
        } catch (MqttException e) {
            e.printStackTrace();
        }
    }
}