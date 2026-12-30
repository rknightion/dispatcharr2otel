# Changelog

## [1.1.5](https://github.com/rknightion/dispatcharr2otel/compare/v1.1.4...v1.1.5) (2026-12-30)


### Documentation

* describe the dashboard and semantic convention gates ([#212](https://github.com/rknightion/dispatcharr2otel/issues/212)) ([2b8abf3](https://github.com/rknightion/dispatcharr2otel/commit/2b8abf3f438064ad2d6d4f54a40bc8642e75e258))

## [1.1.4](https://github.com/rknightion/dispatcharr2otel/compare/v1.1.3...v1.1.4) (2026-12-28)


### Documentation

* refresh documentation for changes since v1.1.2 ([#199](https://github.com/rknightion/dispatcharr2otel/issues/199)) ([6c62fb7](https://github.com/rknightion/dispatcharr2otel/commit/6c62fb7de04513835770889a6777afe214130cf0))

## [1.1.3](https://github.com/rknightion/dispatcharr2otel/compare/v1.1.2...v1.1.3) (2026-12-27)


### Bug Fixes

* align system event attributes with the registry ([#198](https://github.com/rknightion/dispatcharr2otel/issues/198)) ([3ead04d](https://github.com/rknightion/dispatcharr2otel/commit/3ead04de99eb649956438a424d7066a153310f93))


### Documentation

* clarify plugin setup and delivery checks ([#196](https://github.com/rknightion/dispatcharr2otel/issues/196)) ([1e11365](https://github.com/rknightion/dispatcharr2otel/commit/1e1136531cc8631a87f5595886ec49cda5024955))

## [1.1.2](https://github.com/rknightion/dispatcharr2otel/compare/v1.1.1...v1.1.2) (2026-12-27)


### Bug Fixes

* **dashboard:** include avg rate series in Client transfer rate panel ([#185](https://github.com/rknightion/dispatcharr2otel/issues/185)) ([984efc8](https://github.com/rknightion/dispatcharr2otel/commit/984efc8be700ad5da515fe9953eb5c698489ec81))


### Documentation

* refresh documentation for changes since v1.1.1 ([#187](https://github.com/rknightion/dispatcharr2otel/issues/187)) ([69a5cc9](https://github.com/rknightion/dispatcharr2otel/commit/69a5cc983ea818b5619c80dae811dcde688ddbf9))

## [1.1.1](https://github.com/rknightion/dispatcharr2otel/compare/v1.1.0...v1.1.1) (2026-12-27)


### Bug Fixes

* **otlp:** require HTTPS for non-loopback endpoints with headers ([#181](https://github.com/rknightion/dispatcharr2otel/issues/181)) ([132169a](https://github.com/rknightion/dispatcharr2otel/commit/132169ac01f228601fc2a96e755e917ce394ce99))

## [1.1.0](https://github.com/rknightion/dispatcharr2otel/compare/v1.0.2...v1.1.0) (2026-12-27)


### Features

* report exporter status and clarify connection diagnostics ([#158](https://github.com/rknightion/dispatcharr2otel/issues/158)) ([a7f92ac](https://github.com/rknightion/dispatcharr2otel/commit/a7f92acc14103895330071c4a23eb605529b117d))
* route telemetry per signal and attest release packages ([#163](https://github.com/rknightion/dispatcharr2otel/issues/163)) ([367d38a](https://github.com/rknightion/dispatcharr2otel/commit/367d38a5a5df227c26c97947ae7d25796f1315d7))


### Bug Fixes

* batch metric reads and align host test doubles ([#161](https://github.com/rknightion/dispatcharr2otel/issues/161)) ([d16fbe9](https://github.com/rknightion/dispatcharr2otel/commit/d16fbe9e5d54404fe206fb55e7818e699f3f0e4f))
* clarify settings and distinguish unknown expiry from expired ([#165](https://github.com/rknightion/dispatcharr2otel/issues/165)) ([b6b6de8](https://github.com/rknightion/dispatcharr2otel/commit/b6b6de8d616fab8adc4e982b785b0678e0c4e1d6))
* **dashboard:** collapse optional plugin rows and add empty-state panel guidance ([#174](https://github.com/rknightion/dispatcharr2otel/issues/174)) ([69dc03a](https://github.com/rknightion/dispatcharr2otel/commit/69dc03a9e08496187aa79a08133e379e858fa18d))
* **otlp,signals:** ack OTLP partial rejections, preserve split multiline logs, and fix trace/rate fidelity ([#171](https://github.com/rknightion/dispatcharr2otel/issues/171)) ([51c11b3](https://github.com/rknightion/dispatcharr2otel/commit/51c11b36baa8715b778080690c8efde4c1a2e601))


### Documentation

* refresh documentation for changes since 50f2c4effb86 ([#173](https://github.com/rknightion/dispatcharr2otel/issues/173)) ([cecd770](https://github.com/rknightion/dispatcharr2otel/commit/cecd770af4a32468d022d354a085cd366b61ddaa))
* refresh documentation for changes since 753c6795fd36 ([#167](https://github.com/rknightion/dispatcharr2otel/issues/167)) ([50f2c4e](https://github.com/rknightion/dispatcharr2otel/commit/50f2c4effb86bc6b476a2a13ac6c2b6a0833d763))
* refresh documentation for changes since v1.0.2 ([#162](https://github.com/rknightion/dispatcharr2otel/issues/162)) ([753c679](https://github.com/rknightion/dispatcharr2otel/commit/753c6795fd36f12dc7d7ac368634844328d0a0f6))

## [1.0.2](https://github.com/rknightion/dispatcharr2otel/compare/v1.0.1...v1.0.2) (2026-12-24)


### Bug Fixes

* **plugin:** gate in-process trace capture and bridge export on enable_traces ([#150](https://github.com/rknightion/dispatcharr2otel/issues/150)) ([4ae67ad](https://github.com/rknightion/dispatcharr2otel/commit/4ae67ad193e376d767d411c639c04033a955b722))

## [1.0.1](https://github.com/rknightion/dispatcharr2otel/compare/v1.0.0...v1.0.1) (2026-12-23)


### Bug Fixes

* **dashboard:** distinguish export failures from bridge saturation ([#138](https://github.com/rknightion/dispatcharr2otel/issues/138)) ([685b9bc](https://github.com/rknightion/dispatcharr2otel/commit/685b9bc7fb7d6e6c92e52a88d784ecb1c7c70a0c))
* **metrics:** report one outcome for user collection ([#140](https://github.com/rknightion/dispatcharr2otel/issues/140)) ([cbd50c9](https://github.com/rknightion/dispatcharr2otel/commit/cbd50c97d51c99e4b914992dff317d0c60678960))
* **metrics:** stop before fetching another Redis scan page ([#144](https://github.com/rknightion/dispatcharr2otel/issues/144)) ([9855ea7](https://github.com/rknightion/dispatcharr2otel/commit/9855ea770640cfa21200127a190f389dd23b8065))
* **otlp:** count oversized items as failed exports ([#139](https://github.com/rknightion/dispatcharr2otel/issues/139)) ([1015966](https://github.com/rknightion/dispatcharr2otel/commit/10159668ecda2d6356113cc4d5739f20bf9abc8b))
* **traces:** keep worker signals off the Redis refresh lock ([#134](https://github.com/rknightion/dispatcharr2otel/issues/134)) ([754458b](https://github.com/rknightion/dispatcharr2otel/commit/754458b7e2d7121ed54892645e4169d8232452d4))


### Performance Improvements

* **metrics:** bound independent Redis reads ([#142](https://github.com/rknightion/dispatcharr2otel/issues/142)) ([2e330bc](https://github.com/rknightion/dispatcharr2otel/commit/2e330bc0ffd00c36d1ddb3be6ee83d390ebde572))


### Code Refactoring

* **adapter:** require only the host models and methods in use ([#133](https://github.com/rknightion/dispatcharr2otel/issues/133)) ([bd36277](https://github.com/rknightion/dispatcharr2otel/commit/bd3627731721d4ce9cc99396c2c307f5de0aa879))
* **dashboard:** remove unused generator options ([#143](https://github.com/rknightion/dispatcharr2otel/issues/143)) ([9127311](https://github.com/rknightion/dispatcharr2otel/commit/91273118df8dc0bbf06d216b6033e7f02a15facc))
* **metrics:** share Redis reply error classification ([#146](https://github.com/rknightion/dispatcharr2otel/issues/146)) ([6f2c45f](https://github.com/rknightion/dispatcharr2otel/commit/6f2c45f41bf11cff1c05ee771d943890b9d3704f))


### Documentation

* describe trace bridge saturation without implying loss ([#147](https://github.com/rknightion/dispatcharr2otel/issues/147)) ([0e63c6e](https://github.com/rknightion/dispatcharr2otel/commit/0e63c6e7326b41bf1826bb336da94f8cca714373))
* refresh documentation for changes since e59b0cebbec0 ([#141](https://github.com/rknightion/dispatcharr2otel/issues/141)) ([8c2399d](https://github.com/rknightion/dispatcharr2otel/commit/8c2399daaac54951b997f6a1ff83b6e55784f34a))
* refresh documentation for changes since v1.0.0 ([#137](https://github.com/rknightion/dispatcharr2otel/issues/137)) ([e59b0ce](https://github.com/rknightion/dispatcharr2otel/commit/e59b0cebbec060371a7d54d175531e51c1c43714))

## [1.0.0](https://github.com/rknightion/dispatcharr2otel/compare/v0.1.0...v1.0.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* move the exporter's own metrics to the shared exporter names ([#121](https://github.com/rknightion/dispatcharr2otel/issues/121))

### Features

* move the exporter's own metrics to the shared exporter names ([#121](https://github.com/rknightion/dispatcharr2otel/issues/121)) ([2b36930](https://github.com/rknightion/dispatcharr2otel/commit/2b3693010927af68836f0a73b21ed3f7bba9396b))


### Documentation

* give every page a kind and a reader, and check it in CI ([#129](https://github.com/rknightion/dispatcharr2otel/issues/129)) ([6c5c270](https://github.com/rknightion/dispatcharr2otel/commit/6c5c270872c151b5eae650d56d9cf14b691e5844))
* keep project-specific checks and remove repeated instructions ([#68](https://github.com/rknightion/dispatcharr2otel/issues/68)) ([7d4b81e](https://github.com/rknightion/dispatcharr2otel/commit/7d4b81e3fc3177556208f0c4989048dc0e699c21))
* optimise GitHub README and visuals for discoverability ([#93](https://github.com/rknightion/dispatcharr2otel/issues/93)) ([22dac92](https://github.com/rknightion/dispatcharr2otel/commit/22dac92e210914589902ee4b84acb339401c9c8f))
* refresh documentation for changes since v0.1.0 ([#126](https://github.com/rknightion/dispatcharr2otel/issues/126)) ([da6e626](https://github.com/rknightion/dispatcharr2otel/commit/da6e62614b62d1a14a5461d7bb76d251b86b2948))

## [0.1.0](https://github.com/rknightion/dispatcharr2otel/compare/v0.1.0...v0.1.0) (2026-12-09)


### Features

* add an example Grafana dashboard ([#34](https://github.com/rknightion/dispatcharr2otel/issues/34)) ([273a9e3](https://github.com/rknightion/dispatcharr2otel/commit/273a9e365ad560e02a330b537b6c939b64c3f875))
* add plugin settings, durable state and OTLP transport ([#17](https://github.com/rknightion/dispatcharr2otel/issues/17)) ([0b439d9](https://github.com/rknightion/dispatcharr2otel/commit/0b439d906561e0426495a90ec808ce5f17e47e75))
* collect Dispatcharr metrics with bounded client identity ([#20](https://github.com/rknightion/dispatcharr2otel/issues/20)) ([ab70685](https://github.com/rknightion/dispatcharr2otel/commit/ab70685853b3a85b126f6768c74c3c72958f5334))
* collect redacted logs and correlate Dispatcharr traces ([#22](https://github.com/rknightion/dispatcharr2otel/issues/22)) ([9770169](https://github.com/rknightion/dispatcharr2otel/commit/97701690b4e62cd702f18845ca1cb65d167477d9))
* define the telemetry schema and enforce generation in CI ([#12](https://github.com/rknightion/dispatcharr2otel/issues/12)) ([1215909](https://github.com/rknightion/dispatcharr2otel/commit/1215909eec4c7d86a01583f928a1807e8aa3dffa))
* log export failures and export more speed test fields ([#35](https://github.com/rknightion/dispatcharr2otel/issues/35)) ([1ddd7a4](https://github.com/rknightion/dispatcharr2otel/commit/1ddd7a4b86d8d6b5a7a169c942a2b8baa715712b))
* validate telemetry on the wire and document dev rollout ([#27](https://github.com/rknightion/dispatcharr2otel/issues/27)) ([d891374](https://github.com/rknightion/dispatcharr2otel/commit/d891374c5558b7287233d3cef8b151ec7fd504f0))
* wire the leader telemetry service and shutdown ([#24](https://github.com/rknightion/dispatcharr2otel/issues/24)) ([3c146f2](https://github.com/rknightion/dispatcharr2otel/commit/3c146f27711394a71a220875afe9da908c923053))


### Bug Fixes

* give presence and index gauges annotation units ([#33](https://github.com/rknightion/dispatcharr2otel/issues/33)) ([1cfb558](https://github.com/rknightion/dispatcharr2otel/commit/1cfb558b99102a74fe305dbf11933a262ad100aa))
* name the cause of network-level export failures ([#37](https://github.com/rknightion/dispatcharr2otel/issues/37)) ([30dd6cf](https://github.com/rknightion/dispatcharr2otel/commit/30dd6cfea91c0a45829ee838ddea0c24ee90e2c5))
* use guarded HTTP factories in manifest v2 ([#30](https://github.com/rknightion/dispatcharr2otel/issues/30)) ([cde26e1](https://github.com/rknightion/dispatcharr2otel/commit/cde26e1ffc4a9065f32a311d5c20edb6cc311487))
