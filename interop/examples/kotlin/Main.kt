import kotlin.system.exitProcess

/** Runs the example that the first argument names, as an app would call its function. */
suspend fun main(arguments: Array<String>) {
    when (val example = arguments.single()) {
        "countdown" -> countdown.countDown()
        "parrot" -> parrot.talk()
        "weather" -> weather.showForecast()
        else -> error("there is no example $example")
    }
    // The library's threads keep a JVM running (#1497), which an app's process doesn't wait for.
    exitProcess(0)
}
