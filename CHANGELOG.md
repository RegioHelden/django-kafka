# Changelog

## [v5.3.1](https://github.com/RegioHelden/django-kafka/tree/v5.3.1) (2026-12-10)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.3.0...v5.3.1)

**Fixed bugs:**

- fix: log consumer error events without a topic [\#429](https://github.com/RegioHelden/django-kafka/pull/429) (@bodja)

## [v5.3.0](https://github.com/RegioHelden/django-kafka/tree/v5.3.0) (2026-12-02)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.2.0...v5.3.0)

**Implemented enhancements:**

- feat: replace lookup\_field with lookup\_fields and add get\_deletion\_lookup\_kwargs hook, refs \#409 [\#423](https://github.com/RegioHelden/django-kafka/pull/423) (@stefan-cardnell-rh)
- feat: add TimeFromEpochMicrosTransform, refs https://github.com/Regio… [\#419](https://github.com/RegioHelden/django-kafka/pull/419) (@kseniyapotter)

**Merged pull requests:**

- Updates from modulesync [\#421](https://github.com/RegioHelden/django-kafka/pull/421) (@regiohelden-dev)
- Update dependency django-temporalio to v5 [\#420](https://github.com/RegioHelden/django-kafka/pull/420) (@renovate[bot])
- Update postgres Docker tag to v19 [\#417](https://github.com/RegioHelden/django-kafka/pull/417) (@renovate[bot])
- Update dependency Faker to v40.63.0 [\#416](https://github.com/RegioHelden/django-kafka/pull/416) (@renovate[bot])
- Update astral-sh/setup-uv action to v10.4.0 [\#415](https://github.com/RegioHelden/django-kafka/pull/415) (@renovate[bot])
- Update dependency confluent-kafka to v2.16.2 [\#414](https://github.com/RegioHelden/django-kafka/pull/414) (@renovate[bot])
- Update dependency ruff to v0.17.6 [\#408](https://github.com/RegioHelden/django-kafka/pull/408) (@renovate[bot])

## [v5.2.0](https://github.com/RegioHelden/django-kafka/tree/v5.2.0) (2026-11-23)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.1.2...v5.2.0)

**Implemented enhancements:**

- feat: make lookup\_field behaviour explicit in ModelTopicConsumer and allow ModelSync to override it, refs \#409 [\#410](https://github.com/RegioHelden/django-kafka/pull/410) (@stefan-cardnell-rh)

**Fixed bugs:**

- fix: dont enforce lookup field value, refs \#409 [\#412](https://github.com/RegioHelden/django-kafka/pull/412) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update dependency psycopg to v3.3.9 [\#407](https://github.com/RegioHelden/django-kafka/pull/407) (@renovate[bot])
- Update dependency django to v6.1.3 [\#406](https://github.com/RegioHelden/django-kafka/pull/406) (@renovate[bot])
- Update dependency Faker to v40.54.0 [\#405](https://github.com/RegioHelden/django-kafka/pull/405) (@renovate[bot])
- Update dependency confluent-kafka to v2.16.1 [\#404](https://github.com/RegioHelden/django-kafka/pull/404) (@renovate[bot])
- Updates from modulesync [\#403](https://github.com/RegioHelden/django-kafka/pull/403) (@regiohelden-dev)
- Update dependency django-temporalio to v4.1.0 [\#402](https://github.com/RegioHelden/django-kafka/pull/402) (@renovate[bot])
- Update actions/setup-python action to v7.1.0 [\#401](https://github.com/RegioHelden/django-kafka/pull/401) (@renovate[bot])
- Update dependency ruff to v0.17.4 [\#400](https://github.com/RegioHelden/django-kafka/pull/400) (@renovate[bot])
- Update astral-sh/setup-uv action to v10.3.3 [\#399](https://github.com/RegioHelden/django-kafka/pull/399) (@renovate[bot])

## [v5.1.2](https://github.com/RegioHelden/django-kafka/tree/v5.1.2) (2026-10-22)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.1.1...v5.1.2)

**Fixed bugs:**

- Two fixes in the relations resolver [\#395](https://github.com/RegioHelden/django-kafka/pull/395) (@bodja)

**Merged pull requests:**

- Infrastructure updates 2026-10-22 [\#397](https://github.com/RegioHelden/django-kafka/pull/397) (@regiohelden-dev)
- Update astral-sh/setup-uv action to v10.3.1 [\#396](https://github.com/RegioHelden/django-kafka/pull/396) (@renovate[bot])
- Infrastructure updates 2026-10-21 [\#394](https://github.com/RegioHelden/django-kafka/pull/394) (@regiohelden-dev)
- Update dependency django-temporalio to v4 [\#393](https://github.com/RegioHelden/django-kafka/pull/393) (@renovate[bot])
- Update dependency setuptools to v84.2.1 [\#391](https://github.com/RegioHelden/django-kafka/pull/391) (@renovate[bot])
- Update dependency ruff to v0.17.1 [\#390](https://github.com/RegioHelden/django-kafka/pull/390) (@renovate[bot])
- Update astral-sh/setup-uv action to v10.3.0 [\#389](https://github.com/RegioHelden/django-kafka/pull/389) (@renovate[bot])
- Update dependency Faker to v40.43.0 [\#388](https://github.com/RegioHelden/django-kafka/pull/388) (@renovate[bot])
- Update dependency confluent-kafka to v2.16.0 [\#387](https://github.com/RegioHelden/django-kafka/pull/387) (@renovate[bot])
- Update dependency django to v6.1.2 [\#386](https://github.com/RegioHelden/django-kafka/pull/386) (@renovate[bot])

## [v5.1.1](https://github.com/RegioHelden/django-kafka/tree/v5.1.1) (2026-10-06)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.1.0...v5.1.1)

**Fixed bugs:**

- fix: derive relations off the event loop [\#384](https://github.com/RegioHelden/django-kafka/pull/384) (@bodja)

**Merged pull requests:**

- Update VSCode common-utils to 2.7.0, ruff to 0.16.10, ty VSCode to 2026.76.0 and uv to 0.12.23 [\#382](https://github.com/RegioHelden/django-kafka/pull/382) (@regiohelden-dev)
- Update dependency ruff to v0.16.10 [\#381](https://github.com/RegioHelden/django-kafka/pull/381) (@renovate[bot])
- Update dependency Faker to v40.40.0 [\#377](https://github.com/RegioHelden/django-kafka/pull/377) (@renovate[bot])

## [v5.1.0](https://github.com/RegioHelden/django-kafka/tree/v5.1.0) (2026-09-30)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v5.0.0...v5.1.0)

**Implemented enhancements:**

- Add transforms [\#359](https://github.com/RegioHelden/django-kafka/pull/359) (@rh-sp)

**Fixed bugs:**

- fix: auto-detect relations for nullable fks [\#378](https://github.com/RegioHelden/django-kafka/pull/378) (@bodja)

## [v5.0.0](https://github.com/RegioHelden/django-kafka/tree/v5.0.0) (2026-09-25)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v4.0.0...v5.0.0)

**Breaking changes:**

- feat: resolve relations via consume transforms [\#373](https://github.com/RegioHelden/django-kafka/pull/373) (@bodja)

**Merged pull requests:**

- Update devcontainers/common-utils to 2.6.0, ruff to 0.16.9, ruff VSCode to 2026.84.0, ty to 0.0.84, ty VSCode to 2026.74.0, setup-uv to 10.2.0 and uv to 0.12.19 [\#374](https://github.com/RegioHelden/django-kafka/pull/374) (@regiohelden-dev)
- Update astral-sh/setup-uv action to v10.2.0 [\#372](https://github.com/RegioHelden/django-kafka/pull/372) (@renovate[bot])
- Update dependency ubuntu to v26 [\#371](https://github.com/RegioHelden/django-kafka/pull/371) (@renovate[bot])
- Update dependency psycopg to v3.3.6 [\#370](https://github.com/RegioHelden/django-kafka/pull/370) (@renovate[bot])
- Update dependency ruff to v0.16.9 [\#369](https://github.com/RegioHelden/django-kafka/pull/369) (@renovate[bot])
- Update ruff to 0.16.7, ruff VSCode to 2026.80.0, ty to 0.0.81, uv to 0.12.14 and setup-uv to 10.1.0 [\#368](https://github.com/RegioHelden/django-kafka/pull/368) (@regiohelden-dev)
- Update dependency Faker to v40.39.0 [\#364](https://github.com/RegioHelden/django-kafka/pull/364) (@renovate[bot])
- Update astral-sh/setup-uv action to v10.1.0 [\#363](https://github.com/RegioHelden/django-kafka/pull/363) (@renovate[bot])
- Update dependency ruff to v0.16.7 [\#362](https://github.com/RegioHelden/django-kafka/pull/362) (@renovate[bot])
- Update dependency confluent-kafka to v2.15.1 [\#361](https://github.com/RegioHelden/django-kafka/pull/361) (@renovate[bot])

## [v4.0.0](https://github.com/RegioHelden/django-kafka/tree/v4.0.0) (2026-09-15)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v3.1.0...v4.0.0)

**Breaking changes:**

- Drop support for Django 4.2, use Python 3.13 on devcontainer and tests [\#356](https://github.com/RegioHelden/django-kafka/pull/356) (@regiohelden-dev)

**Fixed bugs:**

- fix: requeue messages abandoned by a resolve run [\#365](https://github.com/RegioHelden/django-kafka/pull/365) (@bodja)

**Merged pull requests:**

- Update ruff to 0.16.6, ruff VSCode to 2026.78.0 and uv to 0.12.10 [\#358](https://github.com/RegioHelden/django-kafka/pull/358) (@regiohelden-dev)
- Remove Django 4.2 tests [\#355](https://github.com/RegioHelden/django-kafka/pull/355) (@lociii)
- Add tests for Django 6.1 [\#353](https://github.com/RegioHelden/django-kafka/pull/353) (@lociii)
- Update ruff to 0.16.5, ruff VSCode to 2026.76.0, ty to 0.0.78, ty VSCode to 2026.70.0, action setup-uv to 10.0.1 and uv to 0.12.9 [\#352](https://github.com/RegioHelden/django-kafka/pull/352) (@regiohelden-dev)
- Update dependency psycopg to v3.3.5 - autoclosed [\#351](https://github.com/RegioHelden/django-kafka/pull/351) (@renovate[bot])
- Update dependency Faker to v40.38.0 [\#350](https://github.com/RegioHelden/django-kafka/pull/350) (@renovate[bot])
- Update dependency django-temporalio to v3 [\#349](https://github.com/RegioHelden/django-kafka/pull/349) (@renovate[bot])
- Update astral-sh/setup-uv action to v10 [\#348](https://github.com/RegioHelden/django-kafka/pull/348) (@renovate[bot])
- fix: update documentation, refs \#338 [\#346](https://github.com/RegioHelden/django-kafka/pull/346) (@stefan-cardnell-rh)
- Update dependency setuptools to v84 [\#337](https://github.com/RegioHelden/django-kafka/pull/337) (@renovate[bot])
- Update dependency ruff to v0.16.5 [\#336](https://github.com/RegioHelden/django-kafka/pull/336) (@renovate[bot])
- Update dependency django to v6.1.1 [\#335](https://github.com/RegioHelden/django-kafka/pull/335) (@renovate[bot])

## [v3.1.0](https://github.com/RegioHelden/django-kafka/tree/v3.1.0) (2026-08-12)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v3.0.2...v3.1.0)

**Implemented enhancements:**

- fix: use the value first to obtain the lookup ID in ModelTopicConsumer.get\_lookup\_kwargs, refs \#338 [\#344](https://github.com/RegioHelden/django-kafka/pull/344) (@stefan-cardnell-rh)

## [v3.0.2](https://github.com/RegioHelden/django-kafka/tree/v3.0.2) (2026-08-11)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v3.0.1...v3.0.2)

**Fixed bugs:**

- revert "fix: use the value first to obtain the lookup ID in ModelTopicConsumer.get\_lookup\_kwargs, refs \#338" [\#342](https://github.com/RegioHelden/django-kafka/pull/342) (@stefan-cardnell-rh)

## [v3.0.1](https://github.com/RegioHelden/django-kafka/tree/v3.0.1) (2026-08-11)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v3.0.0...v3.0.1)

**Fixed bugs:**

- fix: use the value first to obtain the lookup ID in ModelTopicConsumer.get\_lookup\_kwargs, refs \#338 [\#340](https://github.com/RegioHelden/django-kafka/pull/340) (@stefan-cardnell-rh)
- fix: replay waiting messages in numeric offset order [\#339](https://github.com/RegioHelden/django-kafka/pull/339) (@bodja)

**Merged pull requests:**

- Library updates, make ssh keys and git config available in devcontainer [\#333](https://github.com/RegioHelden/django-kafka/pull/333) (@regiohelden-dev)
- Update dependency ruff to v0.16.1 [\#328](https://github.com/RegioHelden/django-kafka/pull/328) (@renovate[bot])
- Update astral-sh/setup-uv action to v9 [\#327](https://github.com/RegioHelden/django-kafka/pull/327) (@renovate[bot])
- Update actions/setup-python action to v7 [\#326](https://github.com/RegioHelden/django-kafka/pull/326) (@renovate[bot])
- Update actions/checkout action to v7.0.1 [\#325](https://github.com/RegioHelden/django-kafka/pull/325) (@renovate[bot])
- Update dependency Faker to v40.36.0 [\#314](https://github.com/RegioHelden/django-kafka/pull/314) (@renovate[bot])
- Update dependency django to v6.0.7 [\#312](https://github.com/RegioHelden/django-kafka/pull/312) (@renovate[bot])

## [v3.0.0](https://github.com/RegioHelden/django-kafka/tree/v3.0.0) (2026-07-30)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v2.0.0...v3.0.0)

**Breaking changes:**

- fix: remove KeyOffsetTracker, refs \#112 [\#331](https://github.com/RegioHelden/django-kafka/pull/331) (@stefan-cardnell-rh)

**Implemented enhancements:**

- fix: remove DbzModelTopicConsumer and use sensible defaults in ModelTopicConsumer, refs \#329 [\#330](https://github.com/RegioHelden/django-kafka/pull/330) (@stefan-cardnell-rh)

## [v2.0.0](https://github.com/RegioHelden/django-kafka/tree/v2.0.0) (2026-07-16)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.5.0...v2.0.0)

**Breaking changes:**

- fix: consume tombstones immediately instead of queueing them [\#321](https://github.com/RegioHelden/django-kafka/pull/321) (@bodja)

## [v1.5.0](https://github.com/RegioHelden/django-kafka/tree/v1.5.0) (2026-07-15)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.4.0...v1.5.0)

**Implemented enhancements:**

- fix: skip relations with null fk values in python sink [\#319](https://github.com/RegioHelden/django-kafka/pull/319) (@bodja)

**Merged pull requests:**

- Updates from modulesync [\#318](https://github.com/RegioHelden/django-kafka/pull/318) (@regiohelden-dev)

## [v1.4.0](https://github.com/RegioHelden/django-kafka/tree/v1.4.0) (2026-07-15)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.3.1...v1.4.0)

**Implemented enhancements:**

- fix: reduce relations resolver database load [\#316](https://github.com/RegioHelden/django-kafka/pull/316) (@bodja)

**Merged pull requests:**

- Updates from modulesync [\#315](https://github.com/RegioHelden/django-kafka/pull/315) (@regiohelden-dev)
- Update git VSCode feature to 1.3.7, ruff to 0.15.20, ruff VSCode to 2026.56.0, ty to 0.0.56, ty VSCode to 2026.60.0, astral-sh/setup-uv to 8.3.0, uv to 0.11.26 [\#310](https://github.com/RegioHelden/django-kafka/pull/310) (@regiohelden-dev)
- Update astral-sh/setup-uv action to v8.3.0 [\#309](https://github.com/RegioHelden/django-kafka/pull/309) (@renovate[bot])
- Update dependency setuptools to v83 [\#308](https://github.com/RegioHelden/django-kafka/pull/308) (@renovate[bot])
- Update dependency Faker to v40.28.1 [\#307](https://github.com/RegioHelden/django-kafka/pull/307) (@renovate[bot])
- Update dependency confluent-kafka to v2.15.0 [\#306](https://github.com/RegioHelden/django-kafka/pull/306) (@renovate[bot])
- Update ruff to 0.15.19, ty to 0.0.53, actions/setup-python to 6.3.0 and uv to 0.11.24 [\#304](https://github.com/RegioHelden/django-kafka/pull/304) (@regiohelden-dev)
- Update actions/setup-python action to v6.3.0 [\#303](https://github.com/RegioHelden/django-kafka/pull/303) (@renovate[bot])
- Update dependency ruff to v0.15.19 [\#302](https://github.com/RegioHelden/django-kafka/pull/302) (@renovate[bot])
- Update ruff to 0.15.18, ruff VSCode to 2026.54.0, ty to 0.0.52, ty VSCode to 2026.58.0 and uv to 0.11.23 [\#301](https://github.com/RegioHelden/django-kafka/pull/301) (@regiohelden-dev)
- Update actions/checkout action to v7 [\#297](https://github.com/RegioHelden/django-kafka/pull/297) (@renovate[bot])
- Update dependency ruff to v0.15.18 [\#296](https://github.com/RegioHelden/django-kafka/pull/296) (@renovate[bot])

## [v1.3.1](https://github.com/RegioHelden/django-kafka/tree/v1.3.1) (2026-06-19)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.3.0...v1.3.1)

**Fixed bugs:**

- fix: kafka\_skip must be set and saved unconditionally to avoid concurrency errors, refs \#298 [\#299](https://github.com/RegioHelden/django-kafka/pull/299) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update ty to 0.0.50 [\#295](https://github.com/RegioHelden/django-kafka/pull/295) (@regiohelden-dev)
- Update ruff to 0.15.17, ruff VSCode to 2026.52.0, ty to 0.0.49, ty VSCode to 2026.56.0, RegioHelden/github-reusable-workflows to v2.9.0, astral-sh/setup-uv to 8.2.0, uv to 0.11.21 [\#290](https://github.com/RegioHelden/django-kafka/pull/290) (@regiohelden-dev)
- Update dependency Faker to v40.23.0 [\#287](https://github.com/RegioHelden/django-kafka/pull/287) (@renovate[bot])
- Update dependency ruff to v0.15.17 [\#286](https://github.com/RegioHelden/django-kafka/pull/286) (@renovate[bot])
- Update astral-sh/setup-uv action to v8.2.0 [\#285](https://github.com/RegioHelden/django-kafka/pull/285) (@renovate[bot])
- Update dependency django to v6.0.6 [\#284](https://github.com/RegioHelden/django-kafka/pull/284) (@renovate[bot])
- Update dependency confluent-kafka to v2.14.2 [\#283](https://github.com/RegioHelden/django-kafka/pull/283) (@renovate[bot])

## [v1.3.0](https://github.com/RegioHelden/django-kafka/tree/v1.3.0) (2026-06-17)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.2.0...v1.3.0)

**Implemented enhancements:**

- fix: don't silently consume messages with queued predecessors [\#293](https://github.com/RegioHelden/django-kafka/pull/293) (@bodja)

**Fixed bugs:**

- fix: waiting message admin, refs \#291 [\#292](https://github.com/RegioHelden/django-kafka/pull/292) (@stefan-cardnell-rh)

## [v1.2.0](https://github.com/RegioHelden/django-kafka/tree/v1.2.0) (2026-06-11)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.1.1...v1.2.0)

**Implemented enhancements:**

- feat: implement "ModelSync" interface. [\#266](https://github.com/RegioHelden/django-kafka/pull/266) (@bodja)

**Merged pull requests:**

- Update dependency Faker to v40.21.0 [\#282](https://github.com/RegioHelden/django-kafka/pull/282) (@renovate[bot])
- Pin GitHub actions dependencies [\#281](https://github.com/RegioHelden/django-kafka/pull/281) (@renovate[bot])
- Update ty to 0.0.42, ty VSCode to 2026.52.0 and uv to 0.11.18 [\#280](https://github.com/RegioHelden/django-kafka/pull/280) (@regiohelden-dev)
- Update dependency Faker to v40.20.0 [\#279](https://github.com/RegioHelden/django-kafka/pull/279) (@renovate[bot])
- Update ruff to 0.15.15, ruff VSCode to 2026.46.0, ty to 0.0.40 and uv to 0.11.17 [\#278](https://github.com/RegioHelden/django-kafka/pull/278) (@regiohelden-dev)
- Update dependency ruff to v0.15.15 [\#277](https://github.com/RegioHelden/django-kafka/pull/277) (@renovate[bot])
- Update dependency Faker to v40.19.1 [\#276](https://github.com/RegioHelden/django-kafka/pull/276) (@renovate[bot])
- Update ruff to 0.15.14, ruff VSCode to 2026.44.0, ty VSCode to 2026.50.0 and uv to 0.11.16 [\#275](https://github.com/RegioHelden/django-kafka/pull/275) (@regiohelden-dev)
- Update dependency ruff to v0.15.14 [\#274](https://github.com/RegioHelden/django-kafka/pull/274) (@renovate[bot])
- Update VSCode common-utils to 2.5.9, ty to 0.0.38, ty VSCode to 2026.48.0 and uv to 0.11.15 [\#273](https://github.com/RegioHelden/django-kafka/pull/273) (@regiohelden-dev)
- Update devcontainers/features/common-utils to 2.5.8, ruff to 0.15.13, ruff VSCode to 2026.42.0, ty to 0.0.37, ty VSCode to 2026.46.0 and uv to 0.11.1 [\#272](https://github.com/RegioHelden/django-kafka/pull/272) (@regiohelden-dev)
- Update dependency Faker to v40.18.0 [\#271](https://github.com/RegioHelden/django-kafka/pull/271) (@renovate[bot])
- Update dependency ruff to v0.15.13 [\#270](https://github.com/RegioHelden/django-kafka/pull/270) (@renovate[bot])
- Update uv to 0.11.11 [\#269](https://github.com/RegioHelden/django-kafka/pull/269) (@regiohelden-dev)
- Update dependency django to v6.0.5 [\#268](https://github.com/RegioHelden/django-kafka/pull/268) (@renovate[bot])
- Update ruff to 0.15.12, ty to 0.0.34, ty-VSCode to 2026.44.0 and uv to 0.11.9 [\#267](https://github.com/RegioHelden/django-kafka/pull/267) (@regiohelden-dev)
- Update dependency psycopg to v3.3.4 [\#265](https://github.com/RegioHelden/django-kafka/pull/265) (@renovate[bot])
- Update dependency ruff to v0.15.12 [\#264](https://github.com/RegioHelden/django-kafka/pull/264) (@renovate[bot])
- Update astral-sh/setup-uv action to v8 [\#263](https://github.com/RegioHelden/django-kafka/pull/263) (@renovate[bot])
- Update ty to 0.0.32 and ty VSCode to 2026.40.0 [\#262](https://github.com/RegioHelden/django-kafka/pull/262) (@regiohelden-dev)
- Update ty VSCode and setup uv action, pin dependencies [\#261](https://github.com/RegioHelden/django-kafka/pull/261) (@regiohelden-dev)
- Update dependency Faker to v40.15.0 [\#260](https://github.com/RegioHelden/django-kafka/pull/260) (@renovate[bot])
- Update ruff to 0.15.11, ty to 0.0.31 and uv to 0.11.7 [\#259](https://github.com/RegioHelden/django-kafka/pull/259) (@regiohelden-dev)
- Update dependency ruff to v0.15.11 [\#258](https://github.com/RegioHelden/django-kafka/pull/258) (@renovate[bot])
- Update ruff to 0.15.10, ruff VSCode to 2026.40.0 and uv to 0.11.6 [\#257](https://github.com/RegioHelden/django-kafka/pull/257) (@regiohelden-dev)
- Update dependency ruff to v0.15.10 [\#256](https://github.com/RegioHelden/django-kafka/pull/256) (@renovate[bot])
- Update ruff to 0.15.9, ty to 0.0.29, ty VSCode to 2026.36.0 and uv to 0.11.4 [\#255](https://github.com/RegioHelden/django-kafka/pull/255) (@regiohelden-dev)
- Update dependency django to v6.0.4 [\#254](https://github.com/RegioHelden/django-kafka/pull/254) (@renovate[bot])
- Update dependency faker to v40.13.0 [\#253](https://github.com/RegioHelden/django-kafka/pull/253) (@renovate[bot])
- Update dependency confluent-kafka to v2.14.0 [\#252](https://github.com/RegioHelden/django-kafka/pull/252) (@renovate[bot])
- Update dependency ruff to v0.15.9 [\#251](https://github.com/RegioHelden/django-kafka/pull/251) (@renovate[bot])
- Update ruff to 0.15.8, ty to 0.0.26, ty VSCode to 2026.32.0, uv to 0.11.2 and reusable workflows to 2.8.1 [\#250](https://github.com/RegioHelden/django-kafka/pull/250) (@regiohelden-dev)
- Update dependency faker to v40.12.0 - autoclosed [\#249](https://github.com/RegioHelden/django-kafka/pull/249) (@renovate[bot])
- Update ruff to 0.15.7, ruff VSCode to 2026.38.0, ty to 0.0.25, ty VSCode to 2026.30.0 and uv to 0.11.1 [\#248](https://github.com/RegioHelden/django-kafka/pull/248) (@regiohelden-dev)
- Update dependency faker to v40.11.1 [\#247](https://github.com/RegioHelden/django-kafka/pull/247) (@renovate[bot])
- Update dependency ruff to v0.15.8 [\#246](https://github.com/RegioHelden/django-kafka/pull/246) (@renovate[bot])
- Update uv to 0.10.11 [\#245](https://github.com/RegioHelden/django-kafka/pull/245) (@regiohelden-dev)
- chore\(deps\): update dependency faker to v40.11.0 [\#244](https://github.com/RegioHelden/django-kafka/pull/244) (@renovate[bot])
- Update ruff to 0.15.6, ty to 0.0.22 and ty VSCode to 2026.24.0 [\#243](https://github.com/RegioHelden/django-kafka/pull/243) (@regiohelden-dev)
- Update dependency ruff to v0.15.6 [\#242](https://github.com/RegioHelden/django-kafka/pull/242) (@renovate[bot])
- Update dependency setuptools to v82.0.1 [\#241](https://github.com/RegioHelden/django-kafka/pull/241) (@renovate[bot])
- Updates common-utils to 2.5.7, ruff to 0.15.5, ty to 0.0.21, ty VSCode to 2026.22.0 and uv to 0.10.9 [\#240](https://github.com/RegioHelden/django-kafka/pull/240) (@regiohelden-dev)
- Update dependency ruff to v0.15.5 [\#239](https://github.com/RegioHelden/django-kafka/pull/239) (@renovate[bot])
- chore\(deps\): update dependency faker to v40.8.0 [\#238](https://github.com/RegioHelden/django-kafka/pull/238) (@renovate[bot])
- Update uv to 0.10.8, ty to 0.0.20 and ty VSCode to 2026.20.0 [\#237](https://github.com/RegioHelden/django-kafka/pull/237) (@regiohelden-dev)
- chore\(deps\): update dependency django to v6.0.3 [\#236](https://github.com/RegioHelden/django-kafka/pull/236) (@renovate[bot])
- chore\(deps\): update dependency confluent-kafka to v2.13.2 [\#235](https://github.com/RegioHelden/django-kafka/pull/235) (@renovate[bot])
- Update uv to 0.10.7, ruff to 0.15.4, ty to 0.0.19, ty VSCode to 2026.18.0 and download-artifact to v8 [\#234](https://github.com/RegioHelden/django-kafka/pull/234) (@regiohelden-dev)
- Update dependency ruff to v0.15.4 - autoclosed [\#233](https://github.com/RegioHelden/django-kafka/pull/233) (@renovate[bot])
- Update uv to 0.10.6, ty to 0.0.18 and ty VSCode to 2026.16.0 [\#232](https://github.com/RegioHelden/django-kafka/pull/232) (@regiohelden-dev)
- Update dependency faker to v40.5.1 [\#227](https://github.com/RegioHelden/django-kafka/pull/227) (@renovate[bot])

## [v1.1.1](https://github.com/RegioHelden/django-kafka/tree/v1.1.1) (2026-02-25)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.1.0...v1.1.1)

**Fixed bugs:**

- fix: set kafka\_skip in bulk\_create if producer suppression active, refs \#19 [\#230](https://github.com/RegioHelden/django-kafka/pull/230) (@stefan-cardnell-rh)

## [v1.1.0](https://github.com/RegioHelden/django-kafka/tree/v1.1.0) (2026-02-25)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.0.1...v1.1.0)

**Implemented enhancements:**

- fix: prevent duplicate deletion events when using kafka\_skip for deletes, refs \#19 [\#228](https://github.com/RegioHelden/django-kafka/pull/228) (@stefan-cardnell-rh)
- fix: add status list filter for WaitingMessageAdmin, refs \#184 [\#226](https://github.com/RegioHelden/django-kafka/pull/226) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update ruff to 0.15.2 [\#225](https://github.com/RegioHelden/django-kafka/pull/225) (@regiohelden-dev)
- chore\(deps\): update dependency ruff to v0.15.2 [\#224](https://github.com/RegioHelden/django-kafka/pull/224) (@renovate[bot])
- Update dependency psycopg to v3.3.3 [\#223](https://github.com/RegioHelden/django-kafka/pull/223) (@renovate[bot])
- Update uv to 0.10.4 [\#222](https://github.com/RegioHelden/django-kafka/pull/222) (@regiohelden-dev)
- Update ruff to 0.15.1, ty to 0.0.17, ty VSCode to 2026.14.0 and uv to 0.10.2 [\#221](https://github.com/RegioHelden/django-kafka/pull/221) (@regiohelden-dev)
- Update dependency ruff to v0.15.1 [\#220](https://github.com/RegioHelden/django-kafka/pull/220) (@renovate[bot])
- Update ruff to 0.15.0, ruff VSCode to 2026.36.0, ty to 0.0.15, ty VSCode to 2026.10.0 and uv to 0.10.0 [\#219](https://github.com/RegioHelden/django-kafka/pull/219) (@regiohelden-dev)
- Update dependency setuptools to 82 [\#218](https://github.com/RegioHelden/django-kafka/pull/218) (@renovate[bot])
- Update dependency faker to 40.4.0 [\#216](https://github.com/RegioHelden/django-kafka/pull/216) (@renovate[bot])
- Update uv to 0.9.29 [\#215](https://github.com/RegioHelden/django-kafka/pull/215) (@regiohelden-dev)
- Update dependency ruff to 0.15.0 [\#214](https://github.com/RegioHelden/django-kafka/pull/214) (@renovate[bot])
- chore\(deps\): update dependency django to v6.0.2 \[security\] [\#213](https://github.com/RegioHelden/django-kafka/pull/213) (@renovate[bot])
- Update uv to 0.9.28 [\#212](https://github.com/RegioHelden/django-kafka/pull/212) (@regiohelden-dev)
- Update ty to 0.0.14 and ty VSCode extension to 2026.8.0 [\#211](https://github.com/RegioHelden/django-kafka/pull/211) (@regiohelden-dev)
- Update VSCode extensions, enable renovate for local requirements [\#210](https://github.com/RegioHelden/django-kafka/pull/210) (@regiohelden-dev)
- Align postgresql credentials with other db vendors in dev environment [\#209](https://github.com/RegioHelden/django-kafka/pull/209) (@regiohelden-dev)
- Update VSCode feature common-utils to 2.5.6 and git to 1.3.5, ruff to 0.14.14 and uv to 0.9.27 [\#208](https://github.com/RegioHelden/django-kafka/pull/208) (@regiohelden-dev)
- Update PostgreSQL in dev environment to 18 [\#207](https://github.com/RegioHelden/django-kafka/pull/207) (@regiohelden-dev)
- Update ty to 0.0.13 and ty VSCode extension to 2026-6-0 [\#206](https://github.com/RegioHelden/django-kafka/pull/206) (@regiohelden-dev)
- Update ty VSCode extension to 2026.4.0 [\#205](https://github.com/RegioHelden/django-kafka/pull/205) (@regiohelden-dev)
- Switch to non-slim Debian image to make VSCode features work [\#204](https://github.com/RegioHelden/django-kafka/pull/204) (@regiohelden-dev)

## [v1.0.1](https://github.com/RegioHelden/django-kafka/tree/v1.0.1) (2026-01-16)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v1.0.0...v1.0.1)

**Fixed bugs:**

- fix: make kafka\_skip uneditable in admin by default, refs \#201 [\#202](https://github.com/RegioHelden/django-kafka/pull/202) (@stefan-cardnell-rh)

**Merged pull requests:**

- Use ty instead of pylance as Python language server in VSCode [\#200](https://github.com/RegioHelden/django-kafka/pull/200) (@regiohelden-dev)
- Update ruff to 0.14.13 and uv to 0.9.26 [\#199](https://github.com/RegioHelden/django-kafka/pull/199) (@regiohelden-dev)
- Update ruff to 0.14.11 and ruff VSCode to 2026.34.0 [\#198](https://github.com/RegioHelden/django-kafka/pull/198) (@regiohelden-dev)

## [v1.0.0](https://github.com/RegioHelden/django-kafka/tree/v1.0.0) (2026-01-07)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.15.2...v1.0.0)

**Breaking changes:**

- Add support for Django 6.0 release, add support for Python 3.14, remove support for EOL Django 5.1 [\#195](https://github.com/RegioHelden/django-kafka/pull/195) (@lociii)

**Merged pull requests:**

- Update ruff to 0.14.10, update uv to 0.9.22, allow installation on Django 6.0 [\#196](https://github.com/RegioHelden/django-kafka/pull/196) (@regiohelden-dev)

## [v0.15.2](https://github.com/RegioHelden/django-kafka/tree/v0.15.2) (2025-12-22)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.15.1...v0.15.2)

**Fixed bugs:**

- fix: kafka\_consume is not working on mac/windows nor python 3.14 due to unsupported process start method, refs \#192 [\#193](https://github.com/RegioHelden/django-kafka/pull/193) (@stefan-cardnell-rh)

## [v0.15.1](https://github.com/RegioHelden/django-kafka/tree/v0.15.1) (2025-12-17)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.14.0...v0.15.1)

**Implemented enhancements:**

- feat: add more fields for the WaitingMessage admin list display, refs \#184 [\#185](https://github.com/RegioHelden/django-kafka/pull/185) (@stefan-cardnell-rh)

**Fixed bugs:**

- Make management command help texts work again [\#179](https://github.com/RegioHelden/django-kafka/pull/179) (@lociii)
- Update dev env Django to 5.2.8 [\#176](https://github.com/RegioHelden/django-kafka/pull/176) (@dependabot[bot])

**Merged pull requests:**

- Update Django dev dependency to 5.2.9 [\#189](https://github.com/RegioHelden/django-kafka/pull/189) (@dependabot[bot])
- Update ruff to 0.14.9, ruff VSCode to 2025.32.0, github-reusable-workflows to 2.8.0, download-artifact to 7, uv to 0.9.17 [\#187](https://github.com/RegioHelden/django-kafka/pull/187) (@regiohelden-dev)
- Force ruff version in VSCode, add modulesync managed linting workflow, update VSCode ruff integration to 2025.30.0 and uv to 0.9.13 [\#183](https://github.com/RegioHelden/django-kafka/pull/183) (@regiohelden-dev)
- Update github-reusable-workflows to 2.7.0 [\#182](https://github.com/RegioHelden/django-kafka/pull/182) (@renovate[bot])
- Update github-reusable-workflows to 2.7.0 and uv to 0.9.11 [\#181](https://github.com/RegioHelden/django-kafka/pull/181) (@regiohelden-dev)
- Update actions/checkout action to v6 [\#180](https://github.com/RegioHelden/django-kafka/pull/180) (@renovate[bot])
- Update uv to 0.9.10 [\#178](https://github.com/RegioHelden/django-kafka/pull/178) (@regiohelden-dev)
- Update uv to 0.9.9 [\#175](https://github.com/RegioHelden/django-kafka/pull/175) (@regiohelden-dev)
- Update uv to 0.9.7 [\#173](https://github.com/RegioHelden/django-kafka/pull/173) (@regiohelden-dev)
- Update uv to 0.9.6 [\#172](https://github.com/RegioHelden/django-kafka/pull/172) (@regiohelden-dev)
- Update RegioHelden/github-reusable-workflows to 2.6.0 [\#171](https://github.com/RegioHelden/django-kafka/pull/171) (@regiohelden-dev)
- Update RegioHelden/github-reusable-workflows to 2.6.0 [\#170](https://github.com/RegioHelden/django-kafka/pull/170) (@renovate[bot])
- Update actions/download-artifact to v5 and uv to 0.9.5 [\#169](https://github.com/RegioHelden/django-kafka/pull/169) (@regiohelden-dev)
- Update github-reusable-workflows to 2.5.0 [\#168](https://github.com/RegioHelden/django-kafka/pull/168) (@regiohelden-dev)
- chore\(deps\): update regiohelden/github-reusable-workflows action to v2.5.0 [\#167](https://github.com/RegioHelden/django-kafka/pull/167) (@renovate[bot])
- Update ruff-vscode to 2025.28.0 and uv to 0.9.2 [\#166](https://github.com/RegioHelden/django-kafka/pull/166) (@regiohelden-dev)
- Update setup-uv action to v7 [\#165](https://github.com/RegioHelden/django-kafka/pull/165) (@regiohelden-dev)
- chore\(deps\): update astral-sh/setup-uv action to v7 [\#164](https://github.com/RegioHelden/django-kafka/pull/164) (@renovate[bot])
- chore\(deps\): bump django from 5.2.6 to 5.2.7 [\#163](https://github.com/RegioHelden/django-kafka/pull/163) (@dependabot[bot])
- chore\(deps\): update postgres docker tag to v18 [\#162](https://github.com/RegioHelden/django-kafka/pull/162) (@renovate[bot])
- Update uv to 0.8.22 [\#161](https://github.com/RegioHelden/django-kafka/pull/161) (@regiohelden-dev)
- Fix renovate json config [\#160](https://github.com/RegioHelden/django-kafka/pull/160) (@regiohelden-dev)
- Update uv to 0.8.20, fix renovate config for modulesync managed workflow files [\#158](https://github.com/RegioHelden/django-kafka/pull/158) (@regiohelden-dev)
- chore\(deps\): update astral-sh/setup-uv action to v6 [\#157](https://github.com/RegioHelden/django-kafka/pull/157) (@renovate[bot])
- chore\(deps\): update actions/setup-python action to v6 [\#156](https://github.com/RegioHelden/django-kafka/pull/156) (@renovate[bot])
- chore\(deps\): update actions/checkout action to v5 - autoclosed [\#155](https://github.com/RegioHelden/django-kafka/pull/155) (@renovate[bot])
- chore\(deps\): update regiohelden/github-reusable-workflows action to v2.4.0 [\#154](https://github.com/RegioHelden/django-kafka/pull/154) (@renovate[bot])
- chore\(deps\): update dependency python to v3.13.7 [\#153](https://github.com/RegioHelden/django-kafka/pull/153) (@renovate[bot])
- chore\(deps\): pin dependency python to 3.12.11 [\#151](https://github.com/RegioHelden/django-kafka/pull/151) (@renovate[bot])
- Update uv to 0.8.18 [\#150](https://github.com/RegioHelden/django-kafka/pull/150) (@regiohelden-dev)
- Use renovate to keep custom workflow.yaml up to date [\#148](https://github.com/RegioHelden/django-kafka/pull/148) (@regiohelden-dev)
- Update vscode-ruff to 2025.26.0 [\#147](https://github.com/RegioHelden/django-kafka/pull/147) (@regiohelden-dev)
- Update uv to 0.8.17 [\#146](https://github.com/RegioHelden/django-kafka/pull/146) (@regiohelden-dev)
- chore\(deps\): bump django from 5.2.4 to 5.2.6 [\#145](https://github.com/RegioHelden/django-kafka/pull/145) (@dependabot[bot])

## [v0.14.0](https://github.com/RegioHelden/django-kafka/tree/v0.14.0) (2025-09-09)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.13.0...v0.14.0)

**Implemented enhancements:**

- feat: implement warm shutdown of the kafka consumers. [\#142](https://github.com/RegioHelden/django-kafka/pull/142) (@bodja)

**Merged pull requests:**

- Update reusable-workflows to 2.4.0 and setup-python to 6 [\#141](https://github.com/RegioHelden/django-kafka/pull/141) (@regiohelden-dev)
- Update uv to 0.8.15 [\#140](https://github.com/RegioHelden/django-kafka/pull/140) (@regiohelden-dev)
- Update uv to 0.8.14 [\#139](https://github.com/RegioHelden/django-kafka/pull/139) (@regiohelden-dev)

## [v0.13.0](https://github.com/RegioHelden/django-kafka/tree/v0.13.0) (2025-08-27)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.12.0...v0.13.0)

**Implemented enhancements:**

- feat: add TopicReproducer for debezium source connector message augmentation, refs \#136 [\#137](https://github.com/RegioHelden/django-kafka/pull/137) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update uv to 0.8.13 [\#135](https://github.com/RegioHelden/django-kafka/pull/135) (@regiohelden-dev)
- Update uv to 0.8.12 and reusable workflows to 2.3.0 [\#134](https://github.com/RegioHelden/django-kafka/pull/134) (@regiohelden-dev)
- Update uv to 0.8.3 [\#133](https://github.com/RegioHelden/django-kafka/pull/133) (@regiohelden-dev)
- Update uv to 0.8.2 [\#132](https://github.com/RegioHelden/django-kafka/pull/132) (@regiohelden-dev)
- Update uv to 0.8.0 [\#131](https://github.com/RegioHelden/django-kafka/pull/131) (@regiohelden-dev)

## [v0.12.0](https://github.com/RegioHelden/django-kafka/tree/v0.12.0) (2025-07-17)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.11.1...v0.12.0)

**Implemented enhancements:**

- feat: improve debug logging, refs \#128 [\#129](https://github.com/RegioHelden/django-kafka/pull/129) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update uv to 0.7.21 [\#127](https://github.com/RegioHelden/django-kafka/pull/127) (@regiohelden-dev)
- Set dependencies in sync config for modulesync to pick them up [\#126](https://github.com/RegioHelden/django-kafka/pull/126) (@lociii)
- Require postgres container from modulesync [\#124](https://github.com/RegioHelden/django-kafka/pull/124) (@lociii)
- Update test dependencies [\#123](https://github.com/RegioHelden/django-kafka/pull/123) (@lociii)

## [v0.11.1](https://github.com/RegioHelden/django-kafka/tree/v0.11.1) (2025-07-08)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.11.0...v0.11.1)

**Fixed bugs:**

- fix: `KeyOffsetTrackerTopic.consume` returns proper value now. [\#120](https://github.com/RegioHelden/django-kafka/pull/120) (@bodja)

## [v0.11.0](https://github.com/RegioHelden/django-kafka/tree/v0.11.0) (2025-07-07)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.10.0...v0.11.0)

**Implemented enhancements:**

- update django-temporalio dependency version [\#117](https://github.com/RegioHelden/django-kafka/pull/117) (@krayevidi)

## [v0.10.0](https://github.com/RegioHelden/django-kafka/tree/v0.10.0) (2025-07-04)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.9.0...v0.10.0)

**Implemented enhancements:**

- feat: implement relations resolver. [\#109](https://github.com/RegioHelden/django-kafka/pull/109) (@bodja)

**Fixed bugs:**

- fix: `ModelMessageProcessor._aget_missing_relation` wrong return value. [\#115](https://github.com/RegioHelden/django-kafka/pull/115) (@bodja)

**Merged pull requests:**

- Update uv to 0.7.19 [\#114](https://github.com/RegioHelden/django-kafka/pull/114) (@regiohelden-dev)
- Update uv to 0.7.18 [\#113](https://github.com/RegioHelden/django-kafka/pull/113) (@regiohelden-dev)
- Update uv to 0.7.17 [\#108](https://github.com/RegioHelden/django-kafka/pull/108) (@regiohelden-dev)
- Update uv to 0.7.15 [\#107](https://github.com/RegioHelden/django-kafka/pull/107) (@regiohelden-dev)
- Updates GitHub reusable workflows to 2.2.4 [\#106](https://github.com/RegioHelden/django-kafka/pull/106) (@regiohelden-dev)
- Update uv to 0.7.14 and vscode ruff to 2025.24.0 [\#105](https://github.com/RegioHelden/django-kafka/pull/105) (@regiohelden-dev)
- Update reusable workflows [\#104](https://github.com/RegioHelden/django-kafka/pull/104) (@lociii)
- Update uv to 0.7.13 [\#102](https://github.com/RegioHelden/django-kafka/pull/102) (@regiohelden-dev)
- Update uv to 0.7.12 [\#101](https://github.com/RegioHelden/django-kafka/pull/101) (@regiohelden-dev)
- Update uv to 0.7.11 [\#100](https://github.com/RegioHelden/django-kafka/pull/100) (@regiohelden-dev)
- Update uv to 0.7.8 [\#98](https://github.com/RegioHelden/django-kafka/pull/98) (@regiohelden-dev)
- chore\(deps\): bump setuptools from 78.1.0 to 78.1.1 [\#97](https://github.com/RegioHelden/django-kafka/pull/97) (@dependabot[bot])
- Update uv to 0.7.7 [\#96](https://github.com/RegioHelden/django-kafka/pull/96) (@regiohelden-dev)
- Update uv to 0.7.6 [\#95](https://github.com/RegioHelden/django-kafka/pull/95) (@regiohelden-dev)
- Update uv to 0.7.5 [\#94](https://github.com/RegioHelden/django-kafka/pull/94) (@regiohelden-dev)

## [v0.9.0](https://github.com/RegioHelden/django-kafka/tree/v0.9.0) (2025-05-16)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.8.0...v0.9.0)

**Implemented enhancements:**

- fix: add retry setting to log every Nth attempt and add more info headers to dead letter topic, refs \#91 [\#92](https://github.com/RegioHelden/django-kafka/pull/92) (@stefan-cardnell-rh)

## [v0.8.0](https://github.com/RegioHelden/django-kafka/tree/v0.8.0) (2025-05-16)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.7.0...v0.8.0)

**Implemented enhancements:**

- Remove unused version from init file [\#85](https://github.com/RegioHelden/django-kafka/pull/85) (@lociii)

**Fixed bugs:**

- fix: resume partitions should resume at the paused offsets, refs \#88 [\#89](https://github.com/RegioHelden/django-kafka/pull/89) (@stefan-cardnell-rh)

**Merged pull requests:**

- Update uv to 0.7.4 [\#87](https://github.com/RegioHelden/django-kafka/pull/87) (@regiohelden-dev)
- Update uv to 0.7.3 [\#86](https://github.com/RegioHelden/django-kafka/pull/86) (@regiohelden-dev)
- Updates from modulesync [\#83](https://github.com/RegioHelden/django-kafka/pull/83) (@regiohelden-dev)

## [v0.7.0](https://github.com/RegioHelden/django-kafka/tree/v0.7.0) (2025-04-28)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.6.0...v0.7.0)

**Implemented enhancements:**

- Removed unused wsgi file from example app [\#67](https://github.com/RegioHelden/django-kafka/pull/67) (@lociii)

**Fixed bugs:**

- fix: fix start command of the "app" container. [\#68](https://github.com/RegioHelden/django-kafka/pull/68) (@bodja)

**Merged pull requests:**

- Updates from modulesync [\#81](https://github.com/RegioHelden/django-kafka/pull/81) (@regiohelden-dev)
- Updates from modulesync [\#80](https://github.com/RegioHelden/django-kafka/pull/80) (@regiohelden-dev)
- Updates from modulesync [\#78](https://github.com/RegioHelden/django-kafka/pull/78) (@regiohelden-dev)
- Updates from modulesync [\#77](https://github.com/RegioHelden/django-kafka/pull/77) (@regiohelden-dev)
- Updates from modulesync [\#76](https://github.com/RegioHelden/django-kafka/pull/76) (@regiohelden-dev)
- Updates from modulesync [\#75](https://github.com/RegioHelden/django-kafka/pull/75) (@regiohelden-dev)
- chore\(deps\): bump regiohelden/github-reusable-workflows from 2.0.0 to 2.1.0 [\#74](https://github.com/RegioHelden/django-kafka/pull/74) (@dependabot[bot])
- Updates from modulesync  [\#73](https://github.com/RegioHelden/django-kafka/pull/73) (@regiohelden-dev)
- Preparations for modulesync rollout [\#72](https://github.com/RegioHelden/django-kafka/pull/72) (@lociii)

## [v0.6.0](https://github.com/RegioHelden/django-kafka/tree/v0.6.0) (2025-04-14)

[Full Changelog](https://github.com/RegioHelden/django-kafka/compare/v0.5.18...v0.6.0)

**Implemented enhancements:**

- Test against Django 5.2 [\#64](https://github.com/RegioHelden/django-kafka/pull/64) (@lociii)
- Introduce reusable workflows [\#62](https://github.com/RegioHelden/django-kafka/pull/62) (@lociii)

**Merged pull requests:**

- feat: introduce "Topic key offset tracker" to resolve race condition … [\#59](https://github.com/RegioHelden/django-kafka/pull/59) (@bodja)

## 0.5.18 (2025-03-31)

**Fixed bugs:**

* Add "Topic key offset tracker" to resolve race condition or missing "relation" messages which are blocking consumers.

## 0.5.17 (2025-02-07)

**Fixed bugs:**

* Fix `Suppression.active` returning `True` even if suppress was not used.

**Implemented enhancements:**

* Update readme `ruff` section.

## 0.5.16 (2025-01-27)

**Implemented enhancements:**

* Integrate ruff and renovate.

## 0.5.15 (2025-02-06)

**Fixed bugs:**

* Suppress messages serialization if producer is suppressed.

## 0.5.14 (2025-01-27)

**Implemented enhancements:**

* Improve logging. Add consumer and topic names to the error message.

## 0.5.13 (2025-01-07)

**Implemented enhancements:**

* Upgrade `confluent-kafka` from `v2.6.2` to `v2.7.0` as recommended by authors.

## 0.5.12 (2024-12-20)

**Fixed bugs:**

* Fix dependency name rename `schema-registry` to `schemaregistry`.

## 0.5.11 (2024-12-20)

**Implemented enhancements:**

* Upgrade `confluent-kafka` which adds support of the list of urls to the `SchemaRegistryClient`.

## 0.5.10 (2024-11-29)

**Implemented enhancements:**

* `settings.RETRY_SETTINGS` takes a `dict` of kwargs to pass to `RetrySettings` class.
* Add `exclude_fields` option to `ModelTopicConsumer` to ignore message value fields.

## 0.5.9 (2024-11-28)

**Implemented enhancements:**

* Add `RETRY_SETTINGS` configuration setting.
* Add blocking retry behaviour and make it the default.

## 0.5.8 (2024-11-19)

**Implemented enhancements:**

* `ModelTopicConsumer.get_defaults` will skip fields not defined on the model.

## 0.5.7 (2024-11-18)

**Implemented enhancements:**

* `@substitute_error` now shows error message of the original error.

## 0.5.6 (2024-11-13)

**Fixed bugs:**

* Fix `DjangoKafka.run_consumers` failing when there are no consumers in the registry.

## 0.5.5 (2024-11-06)

**Implemented enhancements:**

* `./manage.py kafka_connect` command now will exit with `CommandError` in case of any exception.
* New `@substitute_error(errors: Iterable[Type[Exception]], substitution: Type[Exception])` decorator to substitute exceptions.

## 0.5.2 (2024-10-17)

**Implemented enhancements:**

* Added `producer.suppress` decorator.

**Breaking changes:**

* Renamed `KafkaSkipModel` to `KafkaConnectSkipModel`.
* Renamed `KafkaConnectSkipQueryset` to `KafkaConnectSkipQueryset`

## 0.5.1 (2024-10-16)

**Implemented enhancements:**

* `ModelTopicConsumer.sync` returns now the results of the `update_or_create` method.
* Add `days_from_epoch_to_date` function to convert `io.debezium.time.Date` to python `datetime.date`.

## 0.4.1 (2024-09-17)

**Implemented enhancements:**

* Support string-based delete keys in DbzModelTopicConsumer

## 0.4.0 (2024-09-17)

**Implemented enhancements:**

* Add ModelTopicConsumer and DbzModelTopicConsumer 

## 0.3.0 (2024-09-05)

**Implemented enhancements:**

* Add decorator for topic retry and dead letter topic, see `README.md`
* Separate `Topic` class in to `TopicProducer` and `TopicConsumer` classes.

## 0.2.0 (2024-09-04)

* Yanked


