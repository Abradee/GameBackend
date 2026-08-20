package dev.abradee.Service;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.auth.FirebaseAuth;
import com.google.firebase.auth.FirebaseAuthException;
import com.google.firebase.auth.FirebaseToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class AuthService {

    private static final Logger log = LoggerFactory.getLogger(AuthService.class);

    private final Map<String, Long> playerIds = new ConcurrentHashMap<>();
    private final AtomicLong idSequence = new AtomicLong(1);

    public AuthService() {
        initFirebase();
    }

    private void initFirebase() {
        if (!FirebaseApp.getApps().isEmpty()) {
            return;
        }

        try {
            FirebaseOptions options = FirebaseOptions.builder()
                    .setCredentials(GoogleCredentials.getApplicationDefault())
                    .build();

            FirebaseApp.initializeApp(options);
            log.info("Firebase Admin initialized");

        } catch (IOException e) {
            log.error("Failed to initialize Firebase", e);
            throw new RuntimeException("Fatal: Firebase init failed", e);
        }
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