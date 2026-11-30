// Proyecto raíz: solo plugin loader (la configuración de repos está en settings.gradle.kts).
tasks.register("clean", Delete::class) {
    delete(rootProject.buildDir)
}
