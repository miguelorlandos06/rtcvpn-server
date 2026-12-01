import java.util.Properties

plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

// Firma: app/keystore.properties + app/release.jks (gitignored).
val keystoreProperties = Properties()
val keystorePropertiesFile = file("keystore.properties")
val keystoreAvailable = keystorePropertiesFile.exists()
if (keystoreAvailable) keystorePropertiesFile.inputStream().use { keystoreProperties.load(it) }

android {
    namespace = "cu.todus.relayvpn"
    compileSdk = 35

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions {
        jvmTarget = "17"
    }

    defaultConfig {
        applicationId = "cu.todus.relayvpn"
        // java.util.Base64 se usa en mesh/TodusXmpp.kt (API 26+).
        minSdk = 26
        targetSdk = 34
        versionCode = 100
        versionName = "1.0.0-mesh"

        ndk {
            abiFilters.clear()
            abiFilters.add("armeabi-v7a")
        }
    }

    signingConfigs {
        if (keystoreAvailable) {
            create("release") {
                storeFile = file(keystoreProperties.getProperty("storeFile"))
                storePassword = keystoreProperties.getProperty("storePassword")
                keyAlias = keystoreProperties.getProperty("keyAlias")
                keyPassword = keystoreProperties.getProperty("keyPassword")
            }
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
            isShrinkResources = false
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
            if (keystoreAvailable) signingConfig = signingConfigs.getByName("release")
        }
    }

    lint {
        checkReleaseBuilds = false
        abortOnError = false
    }
}

dependencies {
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.appcompat:appcompat:1.7.0")
    implementation("androidx.cardview:cardview:1.0.0")
    implementation("androidx.swiperefreshlayout:swiperefreshlayout:1.1.0")
    // themes.xml usa Theme.Material3.Dark(.NoActionBar) -> Material Components.
    implementation("com.google.android.material:material:1.12.0")
    // org.webrtc.* (PeerConnection/DataChannel), empaqueta libjingle_peerconnection_so.so.
    implementation("io.getstream:stream-webrtc-android:1.3.10")
    testImplementation("junit:junit:4.13.2")
}
