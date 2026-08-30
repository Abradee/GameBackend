package dev.abradee.Service;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.auth.FirebaseAuth;
import com.google.firebase.auth.FirebaseAuthException;
import com.google.firebase.auth.FirebaseToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class AuthService {

    private static final Logger log = LoggerFactory.getLogger(AuthService.class);
    private static final Object INIT_LOCK = new Object();

    private final Map<String, Long> playerIds = new ConcurrentHashMap<>();
    private final AtomicLong idSequence = new AtomicLong(1);

    public AuthService() {
        initFirebase();
    }

    private void initFirebase() {
        if (FirebaseApp.getApps().isEmpty()) {
            synchronized (INIT_LOCK) {
                if (FirebaseApp.getApps().isEmpty()) {
                    String credentialFileName = System.getenv().getOrDefault(
                            "FIREBASE_CONFIG_PATH",
                            "catalxst-game-firebase-adminsdk-fbsvc-a57176d3c7.json"
                    );

                    try (InputStream serviceAccount = getServiceAccountStream(credentialFileName)) {
                        FirebaseOptions options = FirebaseOptions.builder()
                                .setCredentials(GoogleCredentials.fromStream(serviceAccount))
                                .build();

                        FirebaseApp.initializeApp(options);
                        log.info("Firebase Admin initialized successfully using {}", credentialFileName);
                    } catch (IOException e) {
                        log.error("Failed to initialize Firebase with file {}", credentialFileName, e);
                        throw new RuntimeException("Fatal: Firebase init failed", e);
                    }
                }
            }
        }
    }

    private InputStream getServiceAccountStream(String fileName) throws IOException {
        InputStream classPathStream = getClass().getClassLoader().getResourceAsStream(fileName);
        if (classPathStream != null) {
            return classPathStream;
        }
        return new FileInputStream(fileName);
    }

    public long authenticate(String jwt) {
        if (jwt == null || jwt.isBlank()) {
            return -1;
        }

        try {
            FirebaseToken token = FirebaseAuth.getInstance().verifyIdToken(jwt);
            String uid = token.getUid();

            return playerIds.computeIfAbsent(uid, k -> {
                long newId = idSequence.getAndIncrement();
                log.debug("Mapped UID {} -> Player ID {}", uid, newId);
                return newId;
            });

        } catch (FirebaseAuthException e) {
            log.warn("Invalid auth token: {}", e.getMessage());
            return -1;
        } catch (Exception e) {
            log.error("Authentication error", e);
            return -1;
        }
    }
}