# [1.5.0](https://github.com/giacomofoschii/AlmaSpot-BigData/compare/v1.4.0...v1.5.0) (2026-03-27)


### Bug Fixes

* add mode parameter to Job1 and clean up imports in Job2 ([7640322](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/7640322821e67d766c478bf326769caea9e0c96e))
* add newline to processing time and waste course messages in Job1 and Job2 ([2c42049](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/2c420497bb5508ab774feee258010a8e8d7934f1))
* add utility and configuration objects for dataset path management ([1f7bea7](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/1f7bea71a71b12816a85c60234f9bb1acb2e0380))
* change write function job2 ([366b7d9](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/366b7d9d1420507cdc93983b3f63cde645aad3b2))
* correct cast in Job2 columns7 ([5d5a121](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/5d5a1216f94c332b13585f1fca196a93f183dd63))
* enhance dataset processing with optimized job handling and output management ([7a4c980](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/7a4c9801a5592fbedcbe51ebed49b87238e3fcc0))
* fixed for commit ([e9dff93](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/e9dff939d04db77a0595e0880abe319461852f10))
* optimize Jupyter notebooks ([fd697c4](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/fd697c464d19a2328954da3e04233951fa7ab29d))
* refactor Job1 and Job2 for improved efficiency and clarity in data processing ([ebdf6c6](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/ebdf6c67b3a7fb4c59221be149f72ac1fe6261ea))
* refactor Job2 to improve data structure handling and enhance clarity in processing ([19b0efb](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/19b0efb1ceabf00e0a045160ea64d236fc954230))
* remove auto shuffle partitions setting in Job1 for optimization ([20ec264](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/20ec2642daa4e42626b1375ebb0d48f1fab47f96))
* remove unnecessary jobType parameter from getVelocityAndCSV call in Job1 ([b3badb7](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/b3badb767783f18731bd1baadaa950951bad8f49))
* reorder DataFrame columns in Job2 output ([c739e5f](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/c739e5f59a098b1959100ea414699c427ee1dec2))
* restore processing time logs in Job1 and Job2 ([c86dc20](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/c86dc20d3bfcf2c41ce7c3f073d27e7aa6934b7d))
* streamline Job1 execution by removing intermediate DataFrame assignments ([84aa99a](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/84aa99a37eda12237d9a8648d87f4c5f570deea0))
* update aggregation logic in Job1 to include expected_students ([ab42629](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/ab42629975b2102711fa09135e19750c2dccc0dd))
* update column selection in Job1 for improved data clarity ([5c06055](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/5c06055888cff9012d99813e997e160f4e4fab1a))
* update Dockerfile to conditionally run data generator ([88a2c18](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/88a2c18ffd9e8a20737851dcb537c9c4dde48c43))
* update execution time logs in Job1 and Job2 for clarity ([365df70](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/365df70faf1fe3edc34685510118367f2c243590))
* update grouping and selection in Job1 for improved data aggregation ([52d6259](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/52d6259ff44e8b2458d0f72fade2eab1fc5e1293))
* update jupyter notebooks ([20e05f1](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/20e05f158a20da88e967162f8fac04b11dbc0c7c))
* update Jupyter notebooks to correct execution counts and enhance metadata ([1f0f379](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/1f0f379da0f9836aacc77a40372786f02595d33f))
* update logic to exclude duplicates ([e03ccc1](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/e03ccc1e190ace47090cefbd82073fd582b4ee7f))
* update notebook with the changes in the scala file of job1 ([4d4a471](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/4d4a471034dc4f3d93143c229f23f5cb19721e48))
* update notebook with the changes in the scala file of job2 ([88ca2e8](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/88ca2e8e61f13ad316183b94a9195cc05a22ec7a))
* update S3 bucket paths in configuration for dataset management ([28ef25c](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/28ef25c4b8ce588f3cdd125f9be9da81f438421c))


### Features

* add comparison between opt and non opt version ([bc97d29](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/bc97d290075076403dd4c7acf22abf1c709856b3))
* refactor Job1 and Job2 to evidence performance difference ([ac4e5cb](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/ac4e5cb5c42c3d8fc1f5298b9921568877c0ef00))
* update aggregation and logging in Job1 and Job2 ([c7d3867](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/c7d386720aef63e00a87797b1a4976de34219afd))

# [1.4.0](https://github.com/giacomofoschii/AlmaSpot-BigData/compare/v1.3.0...v1.4.0) (2026-03-16)


### Bug Fixes

* enable Job2 execution in Main.scala ([2e5b205](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/2e5b2050fa11661e5edee3d136dc1d469f5fd1d7))
* update docker-compose and Jupyter notebooks ([63f98c1](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/63f98c1539a580284b5fee0a022f82f7d4ba0416))
* updated energy waste python job ([78ec192](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/78ec192d4d6706b76b6a02566f4edcb14f515dbf))


### Features

* enhance Job2 and Main with documentation ([2a7631c](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/2a7631ca356f25747d4d477b6b0f1fa3f145d951))
* updated main class entry point in python notebook ([14efb25](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/14efb25fc5ec96e552d9ed0cbcc147ba3046236b))

# [1.3.0](https://github.com/giacomofoschii/AlmaSpot-BigData/compare/v1.2.0...v1.3.0) (2026-03-16)


### Bug Fixes

* add spotless check ([b447b76](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/b447b761b13aa632f9e9ed040754a690a2102109))


### Features

* add non-optimized job for efficiency analysis ([5ee47bb](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/5ee47bbde1ed8f4c98b7fb972c1c1f75864d0c34))
* add optimized job for efficiency analysis ([8fd4ec4](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/8fd4ec4de33c6ce333819428cb0ec8d4ec625ab5))
* add scala implementation of job ([4bf8103](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/4bf81036aa30acb03caf698a96d123095bf79b3b))
* aligned python notebook to scala code ([202b587](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/202b5870926559eabe59029e5323b1ff978e2478))

# [1.2.0](https://github.com/giacomofoschii/AlmaSpot-BigData/compare/v1.1.0...v1.2.0) (2026-03-10)


### Features

* add Job 2 for energy waste analysis with version 1 and 2 ([bd7361f](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/bd7361f08c5c211254049dfcff2e16211dfe4ec7))
* added job orchestration from main ([8e420a8](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/8e420a860afc3904db3f97a14a17e2ada3933edc))
* fixed Job2 execution ([c83b66b](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/c83b66b766682d7d3f839922e8794fdfbd918495))
* implement energy waste analysis with two execution versions ([8a3bc7b](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/8a3bc7bfc63f091472df693ffe73111c66496014))

# [1.1.0](https://github.com/giacomofoschii/AlmaSpot-BigData/compare/v1.0.2...v1.1.0) (2026-03-06)


### Features

* add initial implementation of Main and job objects ([f9140a4](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/f9140a431e4933672239c14623fbcee386c92193))
* add release jar deployment and update CI ([16a626d](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/16a626da798ad10d2e1bdd528aff5e12f3bf5731))
* added first jobs empty version ([d34380e](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/d34380e70d56fd7c933f8cec2d9f7189433fa62a))

# CHANGELOG

<!-- version list -->

## v1.0.2 (2026-03-03)

### Bug Fixes

- Update dataset directory references from 'dataset' to 'datasets'
  ([#10](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/10),
  [`d19285d`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/d19285d9d8aa28339a7918cb1478f7f883f233a1))


## v1.0.1 (2026-03-03)

### Bug Fixes

- Remove push trigger from Pages deployment workflow
  ([`7caf1b3`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/7caf1b3853e66819119df84075ba03d7fe7b66ae))


## v1.0.0 (2026-03-03)

### Bug Fixes

- Add data generator and update dataset name
  ([#7](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/7),
  [`aa57caa`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/aa57caa5bd37508abf121e615cde93f15d96db4e))

- Remove no_operation_mode ([#7](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/7),
  [`aa57caa`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/aa57caa5bd37508abf121e615cde93f15d96db4e))

- Update dateset name ([#7](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/7),
  [`aa57caa`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/aa57caa5bd37508abf121e615cde93f15d96db4e))

- Update dateset name ([#6](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/6),
  [`e39ce6f`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/e39ce6f294570981714f2f569b0b99e6f4861821))

### Chores

- Add .gitattributes
  ([`e53a9f3`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/e53a9f3dbdd3f61b2ff431cedf547905f7c2b415))

- Add data generator ([#7](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/7),
  [`aa57caa`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/aa57caa5bd37508abf121e615cde93f15d96db4e))

- Add data generator ([#6](https://github.com/giacomofoschii/AlmaSpot-BigData/pull/6),
  [`e39ce6f`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/e39ce6f294570981714f2f569b0b99e6f4861821))

- Move dependabot file
  ([`f89179f`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/f89179f793a8ac1bc2ee06cbea9e206e47f4df1a))

- Remove no_operation_mode from semantic release step
  ([`f2a11a6`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/f2a11a66db542d32648fad472b721fc443ebd560))

- Update dependabot configuration
  ([`cacad4d`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/cacad4d705a17062a42c333dae5d524fbfff5cb4))

- Update dependabot schedule to run daily at 02 am
  ([`ce91bb7`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/ce91bb7a51fc8c620c6499bc9efaa16fe5181a81))

- Update pages to build on every push on main
  ([`5e3a396`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/5e3a396e57ac1fc722a40c1ebc960b817f911823))

- Update permissions and use RELEASE_PAT for GitHub token in release workflow
  ([`f2a11a6`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/f2a11a66db542d32648fad472b721fc443ebd560))

- **deps**: Bump actions/checkout from 4 to 6
  ([`6d8e173`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/6d8e173c7502452b11b2ad875d00a01fcc251485))

- **deps**: Bump actions/setup-java from 4 to 5
  ([`239d370`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/239d370f70952e02e18e57077e78573fce7c8be3))

- **deps**: Bump actions/setup-python from 4 to 6
  ([`3f65876`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/3f658768f5c8ca5a4cec80776bd1c275a05809a5))

- **deps**: Bump actions/upload-pages-artifact from 3 to 4
  ([`3ddcd75`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/3ddcd755977ad0acbef9b1292d4010067ce10c9f))

### Documentation

- Revise README with additional details
  ([`5995331`](https://github.com/giacomofoschii/AlmaSpot-BigData/commit/59953315616d53833b0a497d10bc88d17ce0f4f5))


## v0.1.0 (2026-01-19)

- Initial Release
