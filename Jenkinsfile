pipeline {
  agent {
    kubernetes {
yaml '''
apiVersion: v1
kind: Pod
spec:
  containers:
  - name: gradle
    image: gradle:jdk21
    command: ['sleep']
    args: ['infinity']
    volumeMounts:
    - name: maven-repo
      mountPath: /root/.m2
  - name: kaniko
    image: gcr.io/kaniko-project/executor:debug
    command: ['sleep']
    args: ['infinity']
    volumeMounts:
      - name: registry-credentials
        mountPath: /kaniko/.docker
  volumes:
    - name: maven-repo
      persistentVolumeClaim:
        claimName: maven-repo-pvc
    - name: registry-credentials
      secret:
        secretName: ecr-secret
        items:
        - key: .dockerconfigjson
          path: config.json
'''
    }
  }

  parameters {
    string name: 'DEPLOY_REMOTE_NAME', defaultValue: 'k8s-manager'
    string name: 'DEPLOY_REMOTE_HOST', defaultValue: '172.19.207.198'
    string name: 'DEPLOY_CREDENTIALS_ID', defaultValue: 'k8s-manager-credential'
  }

  environment {
    ACTIVE_PROFILE = "prod"
  }

  stages {
    stage('init') {
      steps {
        container('gradle') {
          sh 'git config --global http.sslVerify false'
        }
      }
    }

    stage('clone') {
      steps {
        container('gradle') {
          checkout scm
        }
      }
    }

    stage('define tag') {
      steps {
        container('gradle') {
          script {
            env.tag = env.BUILD_NUMBER.toInteger() % 2 == 1 ? 'blue' : 'green'
          }
        }
      }
    }

    stage('build') {
      steps {
        container('gradle') {
          script {
            sh 'chmod 755 gradlew'
            sh './gradlew clean build -x test'
            def grd_version = sh(
              script: "cat build.gradle.kts | grep -o 'version = [^,]*' | awk '{print \$3}'",
              returnStdout: true
            ).trim()
            env.version = grd_version
          }
        }
      }
    }

    stage('Docker image Build and push') {
      steps {
        container('kaniko') {
          sh "executor --dockerfile=Dockerfile \
          --context=dir://${env.WORKSPACE} \
          --destination=${DOCKER_REGISTRY_URL}/ailis-prod/mssql-ct-sync-service:prod-${env.version}-${BUILD_NUMBER}"
        }
      }
    }

    stage('deploy') {
      steps {
        script {
          def remote = [:]
          remote.name = "${DEPLOY_REMOTE_NAME}"
          remote.host = "${DEPLOY_REMOTE_HOST}"
          remote.port = 22
          remote.allowAnyHosts = true

          withCredentials([sshUserPrivateKey(credentialsId: "${DEPLOY_CREDENTIALS_ID}", keyFileVariable: 'identity', passphraseVariable: '', usernameVariable: 'userName')]) {
            remote.user = userName
            remote.identityFile = identity
            stage("SSH Docker run") {
              sshCommand remote: remote, command: "sed -e \"s/REPLACE_BUILD_VERSION_NUMBER/prod-${env.version}-${BUILD_NUMBER}/g\" -e \"s/REPLACE_TAG/${env.tag}/g\" ~/workspace/ailis-deploy/ailis/auto-deploy-temp/mssql-ct-sync-deployment.template > ~/workspace/ailis-deploy/ailis/prod/mssql-ct-sync-deployment.yaml"
              sshCommand remote: remote, command: "kubectl apply -f ~/workspace/ailis-deploy/ailis/prod/mssql-ct-sync-deployment.yaml"
            }
          }
        }
      }
    }

    stage('switching LB') {
      steps {
        script {
          def remote = [:]
          remote.name = "${DEPLOY_REMOTE_NAME}"
          remote.host = "${DEPLOY_REMOTE_HOST}"
          remote.port = 22
          remote.allowAnyHosts = true

          withCredentials([sshUserPrivateKey(credentialsId: "${DEPLOY_CREDENTIALS_ID}", keyFileVariable: 'identity', passphraseVariable: '', usernameVariable: 'userName')]) {
            remote.user = userName
            remote.identityFile = identity
            stage("SSH Docker run") {
              sshCommand remote: remote, command: "sh ~/workspace/ailis-deploy/ailis/lb/switchingLb.sh mssql-ct-sync-dep ${env.tag} mssql-ct-sync-service prod"
            }
          }
        }
      }
    }
  }
}
